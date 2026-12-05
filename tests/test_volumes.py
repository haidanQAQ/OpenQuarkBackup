"""分卷规划与分卷 tar 的单元测试。"""
import os
import tarfile
import tempfile
import unittest

from open_quark_backup import packer


class VolumePlanTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.db = os.path.join(self.root, 'prime_backup.db')
        with open(self.db, 'wb') as f:
            f.write(b'\0' * 4096)
        os.makedirs(os.path.join(self.root, 'blobs', 'aa'))
        for i in range(6):
            with open(os.path.join(self.root, 'blobs', 'aa', 'b%d.bin' % i), 'wb') as f:
                f.write(os.urandom(1000))
        self.snapshot = os.path.join(self.root, 'snap.db')
        with open(self.snapshot, 'wb') as f:
            f.write(b'\0' * 2048)

    def tearDown(self):
        self.tmp.cleanup()

    def test_no_limit_is_single_volume(self):
        payload = packer.scan_payload(self.root, self.db)
        vols = packer.plan_volumes(payload, self.snapshot, 0)
        self.assertEqual(len(vols), 1)
        self.assertGreater(vols[0].total_bytes, 0)

    def test_split_respects_limit(self):
        payload = packer.scan_payload(self.root, self.db)
        vols = packer.plan_volumes(payload, self.snapshot, 3000)
        self.assertGreater(len(vols), 1)
        for v in vols:
            # 单文件超过上限时允许独占一卷，所以只断言总量不会严重超标
            self.assertLessEqual(v.total_bytes, 3000 if len(v.files) > 1 else 10 ** 9)
        # 快照体积与库里记的原始库体积不同，所以用"清单里所有文件"的字节数核对
        expected = sum(size for v in vols for _, _, size in v.files)
        self.assertEqual(sum(v.total_bytes for v in vols), expected)

    def test_each_volume_is_valid_tar(self):
        payload = packer.scan_payload(self.root, self.db)
        vols = packer.plan_volumes(payload, self.snapshot, 3000)
        out = os.path.join(self.root, 'out')
        built = packer.build_volume_tars(out, 'pb_test_20260101_000000', vols, payload.total_bytes)
        self.assertEqual(len(built), len(vols))
        names = set()
        for path, size in built:
            self.assertTrue(os.path.isfile(path))
            self.assertGreater(size, 0)
            with tarfile.open(path) as tar:
                names.update(m.name for m in tar.getmembers())
        # 去重后应当覆盖所有文件（含快照）
        self.assertIn('prime_backup.db', names)
        self.assertEqual(len([n for n in names if n.startswith('blobs/')]), 6)

    def test_exclude_dirs(self):
        os.makedirs(os.path.join(self.root, 'export'))
        with open(os.path.join(self.root, 'export', 'old.tar'), 'wb') as f:
            f.write(b'x' * 100)
        payload = packer.scan_payload(self.root, self.db, exclude_dirs=['export'])
        self.assertTrue(all('export/' not in arc for _, arc, _ in payload.files))


class PruneDirTest(unittest.TestCase):
    def test_keep_newest_dirs(self):
        from open_quark_backup.prune import RemoteEntry, decide_prune_dirs
        entries = [
            RemoteEntry('pb_backup_20260101_000000', 0, True),
            RemoteEntry('pb_backup_20260102_000000', 0, True),
            RemoteEntry('pb_backup_20260103_000000', 0, True),
            RemoteEntry('other_dir', 0, True),
            RemoteEntry('pb_backup_20260101_000000.tar', 1234),
        ]
        d = decide_prune_dirs(entries, 'pb_backup_', max_keep=2)
        self.assertEqual([e.name for e in d.to_delete], ['pb_backup_20260101_000000'])
        self.assertEqual(len(d.valid), 3)
        self.assertEqual(len(d.ignored), 2)


if __name__ == '__main__':
    unittest.main()
