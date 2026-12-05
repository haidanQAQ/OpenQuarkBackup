"""
一次完整备份任务的编排：打包 → 上传 → 校验 → 滚动清理。

所有耗时操作都在后台线程里执行，MCDR 主线程只负责接收命令与打日志。
同一时刻只允许一个任务运行（定时与手动共用同一把互斥锁）。
"""

from __future__ import annotations

import os
import posixpath
import threading
import time
from datetime import datetime
from typing import Callable, List, Optional

from . import packer, prune
from .config import ResolvedConfig
from .openlist_api import OpenListClient, OpenListError

#: 任务阶段，用于 ``!!oqb status`` 展示。
PHASE_IDLE = 'idle'
PHASE_PACKING = 'packing'
PHASE_UPLOADING = 'uploading'
PHASE_VERIFYING = 'verifying'
PHASE_PRUNING = 'pruning'


class BackupJob:
    def __init__(self, config: ResolvedConfig, logger, on_finished: Optional[Callable[[dict], None]] = None):
        self.config = config
        self.logger = logger
        self.on_finished = on_finished

        self._lock = threading.Lock()
        self._cancel = threading.Event()
        self._thread: Optional[threading.Thread] = None
        #: 正在运行的那一次任务用的配置快照。``!!oqb reload`` 只更新 ``self.config``，
        #: 跑着的那一次仍然按开跑时的配置走，避免中途换掉 temp_dir/远端目录把流程搞乱。
        self._active_config: Optional[ResolvedConfig] = None

        self.phase = PHASE_IDLE
        self.trigger = ''
        self.started_at: Optional[datetime] = None
        self.finished_at: Optional[datetime] = None
        self.last_ok: Optional[bool] = None
        self.last_error: Optional[str] = None
        self.last_name: Optional[str] = None
        self.last_size = 0
        self.last_uploaded = 0
        self.last_removed: List[str] = []
        self.last_duration = 0.0

    # ------------------------------------------------------------------ 查询
    def update_config(self, config: ResolvedConfig) -> None:
        """
        热重载配置时只替换配置对象，**不重建 BackupJob 实例**。

        互斥锁、取消信号、上次运行结果都挂在这个实例上；重建实例等于把锁也换新的，
        正在跑的任务会失去保护（定时触发可能挤进来并发），``!!oqb status`` 和取消也会
        指向一个空壳。下一次 ``start()`` 会用新配置。
        """
        self.config = config
        self.logger.debug('OpenQuarkBackup 任务配置已更新（下次执行生效）')

    def is_running(self) -> bool:
        return self._lock.locked()

    def cancel(self) -> None:
        self._cancel.set()

    def summary(self) -> dict:
        return {
            'phase': self.phase,
            'trigger': self.trigger,
            'started_at': self.started_at,
            'finished_at': self.finished_at,
            'last_ok': self.last_ok,
            'last_error': self.last_error,
            'last_name': self.last_name,
            'last_size': self.last_size,
            'last_duration': self.last_duration,
            'removed': list(self.last_removed),
        }

    # ------------------------------------------------------------------ 启动
    def start(self, trigger: str) -> bool:
        """非阻塞启动任务；已有任务在跑时返回 False。"""
        if not self._lock.acquire(blocking=False):
            return False
        self._cancel.clear()
        self.trigger = trigger
        self.phase = PHASE_PACKING
        self.started_at = self._now()
        self.finished_at = None
        # 新任务开始时把"上次结果"清掉：否则第二次运行期间 ``!!oqb status`` 会把新包名
        # 和上一次的体积/耗时/成功状态拼在一起显示，看起来像成功了但数字是旧的。
        self.last_ok = None
        self.last_error = None
        self.last_size = 0
        self.last_duration = 0.0
        self.last_removed = []
        self._thread = threading.Thread(
            target=self._run_guarded,
            name='open_quark_backup-worker',
            daemon=True,
        )
        self._thread.start()
        return True

    def _run_guarded(self) -> None:
        started = time.time()
        try:
            self._run()
        except Exception as e:
            self.last_ok = False
            self.last_error = str(e)
            self.logger.error('备份任务失败: {}'.format(e))
        finally:
            self.last_duration = time.time() - started
            self.finished_at = self._now()
            self.phase = PHASE_IDLE
            self._active_config = None
            self._lock.release()
            summary = self.summary()
            if self.on_finished is not None:
                try:
                    self.on_finished(summary)
                except Exception:
                    self.logger.exception('任务完成回调出错')

    def _cfg(self) -> ResolvedConfig:
        """当前这次运行使用的配置（运行中锁定为开跑时的快照）。"""
        return self._active_config or self.config

    # ------------------------------------------------------------------ 主流程
    def _run(self) -> None:
        cfg = self.config
        self._active_config = cfg
        now = datetime.now(cfg.tz)
        name = prune.format_backup_name(cfg.filename_prefix, now)
        remote_path = cfg.remote_dir.rstrip('/') + '/' + name
        self.last_name = name
        self.last_removed = []

        self.logger.info('开始备份（触发方式: {}），目标 {}'.format(self.trigger, remote_path))

        # 1) 基本检查
        if not os.path.isdir(cfg.pb_files_dir):
            raise RuntimeError('PrimeBackup 仓库目录不存在: {}（请检查 pb_files_dir）'.format(cfg.pb_files_dir))
        if not os.path.isfile(cfg.db_path):
            raise RuntimeError('找不到 PrimeBackup 数据库: {}（请检查 pb_files_dir）'.format(cfg.db_path))
        os.makedirs(cfg.temp_dir, exist_ok=True)

        # 2) 数据库快照 → 再扫描 → 再算空间 → 最后打包
        #
        # 顺序很重要：PB 是先往 blobs/packs 落数据、再提交数据库记录的，如果先扫描后快照，
        # 扫描和快照之间新提交的 blob 就会出现"库里记了、包里没有"的缺口，恢复时校验失败。
        # 所以先用在线备份 API 定住数据库这一刻的一致性视图，再按这个视图扫描数据目录。
        tar_path = os.path.join(cfg.temp_dir, name)
        # 快照文件名不能以 '._' 开头：exFAT / macOS 的 AppleDouble 文件正是这个前缀，
        # 会被清理逻辑和运维的过滤规则误当成系统垃圾文件。
        snapshot_path = os.path.join(cfg.temp_dir, 'oqb_snapshot_{}.db'.format(name))
        started_ts = time.time()
        uploaded_size = 0
        volume_paths = []
        try:
            self.phase = PHASE_PACKING
            # 写任何东西之前先看暂存盘够不够：快照本身就要一份数据库大小的空间，
            # 等到 tar 写一半才发现没地方，磁盘已经被写爆了（外接盘写满还会连累服）。
            base_needed = os.path.getsize(cfg.db_path) + packer.wal_size(cfg.db_path)
            packer.check_free_space(cfg.temp_dir, base_needed, cfg.min_free_space_ratio)

            self.logger.info('导出 SQLite 一致性快照 …')
            packer.snapshot_database(cfg.db_path, snapshot_path)
            self._check_cancel()

            payload = packer.scan_payload(cfg.pb_files_dir, cfg.db_path, cfg.exclude_dirs)
            if not payload.files and payload.total_bytes <= 0:
                raise RuntimeError('仓库目录里没有可打包的内容: {}'.format(cfg.pb_files_dir))
            self.logger.info('待打包 {} 个文件，约 {}（数据库 {}）'.format(
                payload.file_count, _human(payload.total_bytes), cfg.db_name))

            # 暂存盘要同时容纳：归档本身 + 数据库快照 + PB 的 -wal 文件（如果还没 checkpoint）
            needed = payload.total_bytes + os.path.getsize(snapshot_path) + packer.wal_size(cfg.db_path)
            packer.check_free_space(cfg.temp_dir, needed, cfg.min_free_space_ratio)

            extra = []
            if cfg.include_pb_config and cfg.pb_config_path:
                if os.path.isfile(cfg.pb_config_path):
                    extra.append((cfg.pb_config_path, 'pb_config/config.json'))
                else:
                    self.logger.warning('include_pb_config=true 但找不到配置文件: {}'.format(cfg.pb_config_path))

            base_name = name[:-4] if name.endswith('.tar') else name
            volume_limit = cfg.volume_size_bytes

            if volume_limit > 0:
                # ---- 分卷模式：每卷是独立 tar，远端放在同名文件夹下
                volumes = packer.plan_volumes(payload, snapshot_path, volume_limit, extra)
                self.logger.info('生成 {} 个分卷（单卷上限 {}）…'.format(
                    len(volumes), _human(volume_limit)))
                built = packer.build_volume_tars(
                    cfg.temp_dir, base_name, volumes, payload.total_bytes,
                    progress=self._on_pack_progress,
                    cancel_check=self._cancel.is_set,
                )
                self._check_cancel()
                total_size = sum(size for _, size in built)
                self.last_size = total_size
                # 分卷模式下远端是「同名文件夹」，把 last_name 换成没有 .tar 的名字，
                # 否则 !!oqb status / 日志里显示的文件名在远端根本不存在
                self.last_name = base_name
                volume_paths = [path for path, _ in built]
                self.logger.info('分卷完成: {} 卷，共 {}'.format(len(built), _human(total_size)))

                remote_folder = cfg.remote_dir.rstrip('/') + '/' + base_name
                self.phase = PHASE_UPLOADING
                client = self._client()
                client.ensure_dir(cfg.remote_dir)
                client.ensure_dir(remote_folder)
                try:
                    for idx, (path, size) in enumerate(built, start=1):
                        self._check_cancel()
                        remote_part = remote_folder + '/' + os.path.basename(path)
                        self.logger.info('上传分卷 {}/{}: {}（{}）'.format(
                            idx, len(built), os.path.basename(path), _human(size)))
                        self._upload_with_retry(client, path, remote_part, size)

                    self.phase = PHASE_VERIFYING
                    self.logger.info('校验远端分卷 …')
                    bad = []
                    for idx, (path, size) in enumerate(built, start=1):
                        remote_part = remote_folder + '/' + os.path.basename(path)
                        if not client.verify(remote_part, size):
                            bad.append(os.path.basename(path))
                    if bad:
                        raise RuntimeError('远端分卷校验失败: {}'.format(', '.join(bad)))
                except Exception:
                    # 上传到一半失败时会留下「只传了几卷」的残缺目录；它的名字完全符合
                    # 备份集命名规则，既会被当成一份有效备份占住 max_keep 名额，恢复时又会
                    # 少数据。失败就尽量删掉，删不掉也要在日志里说清楚。
                    self._remove_remote_folder(client, remote_folder)
                    raise

                self.phase = PHASE_PRUNING
                self._prune(client, remote_folder)
                self.last_ok = True
                self.logger.info('备份成功: {}（{} 卷 / {}，耗时 {:.1f}s）'.format(
                    base_name, len(built), _human(total_size), time.time() - started_ts))
                # 分卷模式已经完成了上传/校验/清理，直接返回；否则会继续执行下面的
                # 单文件尾段（会导致二次“备份成功”日志与空包上传）
                return
            else:
                self.logger.info('生成无压缩 tar 归档 …')
                uploaded_size = packer.build_tar(
                    tar_path, payload, snapshot_path, extra_files=extra,
                    progress=self._on_pack_progress,
                    # 传输取消信号：GB 级归档写十分钟是常事，`!!oqb reload`/插件卸载时
                    # 不能只能干等它写完
                    cancel_check=self._cancel.is_set,
                )
                self.last_size = uploaded_size
                self.logger.info('归档完成: {}（{}）'.format(name, _human(uploaded_size)))
                self._check_cancel()

                # 4) 上传
                self.phase = PHASE_UPLOADING
                client = self._client()
                client.ensure_dir(cfg.remote_dir)
                self._upload_with_retry(client, tar_path, remote_path, uploaded_size)

                # 5) 校验
                self.phase = PHASE_VERIFYING
                self.logger.info('校验远端文件 …')
                if not client.verify(remote_path, uploaded_size):
                    raise RuntimeError('远端校验失败：{} 不存在或大小不一致（本地 {} 字节）'.format(
                        remote_path, uploaded_size))

            # 6) 滚动清理
            self.phase = PHASE_PRUNING
            self._prune(client, remote_path)

            self.last_ok = True
            self.logger.info('备份成功: {}（{}，耗时 {:.1f}s）'.format(
                name, _human(uploaded_size), time.time() - started_ts))
        finally:
            for vp in volume_paths:
                try:
                    if os.path.isfile(vp):
                        os.remove(vp)
                except OSError:
                    pass
            removed = packer.cleanup_artifacts(cfg.temp_dir, tar_path, snapshot_path, started_ts)
            if removed:
                self.logger.debug('已清理本地临时文件: {}'.format(', '.join(os.path.basename(p) for p in removed)))

    # ------------------------------------------------------------------ 子步骤
    def _client(self) -> OpenListClient:
        cfg = self._cfg()
        if not cfg.openlist_token and not (cfg.openlist_username and cfg.openlist_password):
            raise RuntimeError('OpenList 凭据缺失：请填写 openlist_token 或 openlist_username/password')
        return OpenListClient(
            base_url=cfg.openlist_url,
            token=cfg.openlist_token,
            username=cfg.openlist_username,
            password=cfg.openlist_password,
            timeout=float(cfg.timeout_sec),
            as_task=cfg.as_task,
            logger=self.logger,
        )

    def _upload_with_retry(self, client: OpenListClient, tar_path: str, remote_path: str, size: int) -> None:
        cfg = self._cfg()
        attempts = cfg.retry_times + 1
        last_error: Optional[Exception] = None
        for attempt in range(1, attempts + 1):
            self._check_cancel()
            try:
                self.logger.info('上传中（第 {}/{} 次尝试，{}）…'.format(attempt, attempts, _human(size)))
                progress_state = {'last': 0.0, 'last_bytes': 0}

                def on_progress(sent: int, total: int) -> None:
                    now = time.time()
                    if now - progress_state['last'] >= 10.0 or sent == total:
                        progress_state['last'] = now
                        percent = (sent * 100.0 / total) if total else 0.0
                        self.logger.info('上传进度 {:.1f}%（{} / {}）'.format(
                            percent, _human(sent), _human(total)))
                        progress_state['last_bytes'] = sent

                client.upload(tar_path, remote_path, progress=on_progress,
                              cancel_check=self._cancel.is_set)
                return
            except OpenListError as e:
                last_error = e
                self.logger.warning('上传失败（第 {} 次）: {}'.format(attempt, e))
                # 上传已被客户端取消，这里再把任务记录删掉：OpenList 的「待处理」列表包含
                # Errored / WaitingRetry 状态，不清理的话每重试一次就多一条僵尸任务。
                task_id = getattr(client, 'last_task_id', None)
                if task_id:
                    client.delete_task(task_id)
                    client.last_task_id = None
                if attempt < attempts:
                    # 夸克驱动是 NoOverwriteUpload：上一次失败留下的半截文件会让重试
                    # 直接被"同名文件已存在"挡回去，所以先尽量把它删掉再重试。
                    self._remove_remote_file(client, remote_path)
                    # 退避期间也要能被取消唤醒：用 Event.wait 而不是 time.sleep，
                    # 否则卸载插件要等最多 30 秒才退得掉
                    if self._cancel.wait(min(30.0, 5.0 * attempt)):
                        raise RuntimeError('任务已取消')
        raise RuntimeError('上传重试 {} 次后仍失败: {}'.format(attempts, last_error))

    def _remove_remote_file(self, client: OpenListClient, remote_path: str) -> None:
        try:
            client.delete_file(remote_path)
            self.logger.info('已清理上次失败留下的远端文件: {}'.format(remote_path))
        except Exception as e:  # 清理是尽力而为，绝不能盖住真正的上传错误
            self.logger.debug('清理远端残留文件失败 {}: {}'.format(remote_path, e))

    def _remove_remote_folder(self, client: OpenListClient, remote_folder: str) -> None:
        try:
            client.delete_dir(remote_folder)
            self.logger.info('已清理上传失败的残缺分卷目录: {}'.format(remote_folder))
        except Exception as e:
            self.logger.warning('清理残缺分卷目录失败，请手工删除 {}: {}'.format(remote_folder, e))

    def _prune(self, client: OpenListClient, just_uploaded: str) -> None:
        """
        滚动清理：文件形态（单个 .tar）与目录形态（分卷）统一按时间码计数。

        只认名字严格匹配、体积达标（文件）的条目；刚上传的那一份永远跳过。
        """
        cfg = self._cfg()
        if cfg.max_keep <= 0:
            self.logger.info('max_keep={} <= 0，跳过自动清理（永久保留所有备份）'.format(cfg.max_keep))
            return

        try:
            items = client.list_dir(cfg.remote_dir, refresh=True)
        except OpenListError as e:
            self.logger.warning('读取远端目录失败，跳过本次清理: {}'.format(e))
            return

        entries = [prune.RemoteEntry.from_openlist(item) for item in items]
        decision = prune.decide_prune_sets(
            entries,
            filename_prefix=cfg.filename_prefix,
            max_keep=cfg.max_keep,
            min_valid_size_bytes=cfg.min_valid_size_bytes,
        )
        for entry in decision.suspicious:
            self.logger.warning('发现异常备份包（体积 {} 字节，未计入保留配额）: {}'.format(
                entry.size, entry.name))

        if not decision.to_delete:
            self.logger.info('远端现有 {} 份有效备份，未超过 max_keep={}，无需清理'.format(
                len(decision.valid), cfg.max_keep))
            return

        # 远端路径是 POSIX 语义，Windows 上 os.path.basename 认不出 '/' 分隔
        just_name = posixpath.basename(just_uploaded.rstrip('/'))
        for entry in decision.to_delete:
            if entry.name == just_name:
                continue  # 绝不删除刚上传的那一份
            target = cfg.remote_dir.rstrip('/') + '/' + entry.name
            try:
                if entry.is_dir:
                    client.delete_dir(target)
                    self.logger.info('已删除旧备份集: {}'.format(entry.name))
                else:
                    client.delete_file(target)
                    self.logger.info('已删除旧备份: {}'.format(entry.name))
                self.last_removed.append(entry.name)
            except OpenListError as e:
                self.logger.warning('删除旧备份失败 {}: {}'.format(entry.name, e))

    # ------------------------------------------------------------------ 杂项
    def _on_pack_progress(self, done: int, total: int, arcname: str) -> None:
        if total <= 0:
            return
        percent = done * 100.0 / total
        self.logger.info('打包进度 {:.1f}%（{}/{}）{}'.format(
            percent, _human(done), _human(total), ('，当前: ' + arcname) if arcname else ''))

    def _check_cancel(self) -> None:
        if self._cancel.is_set():
            raise RuntimeError('任务已取消')

    def _now(self) -> datetime:
        return datetime.now(self._cfg().tz)


def _human(num: int) -> str:
    """兼容旧调用点，统一走 prune.human_size。"""
    return prune.human_size(num)
