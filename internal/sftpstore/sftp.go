package sftpstore

import (
	"errors"
	"math"
	"os"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
)

type sftpFS struct{ session *sftptransport.Session }

func (s *sftpFS) FreeBytes(name string) (uint64, error) {
	if _, ok := s.session.SFTP.HasExtension("statvfs@openssh.com"); !ok {
		return 0, errors.New("SFTP server does not support statvfs")
	}
	stats, err := s.session.SFTP.StatVFS(name)
	if err != nil {
		return 0, err
	}
	if stats.Frsize != 0 && stats.Bavail > math.MaxUint64/stats.Frsize {
		return 0, errors.New("remote free-space value overflows uint64")
	}
	return stats.Frsize * stats.Bavail, nil
}

func (s *sftpFS) Lstat(name string) (os.FileInfo, error) { return s.session.SFTP.Lstat(name) }
func (s *sftpFS) RealPath(name string) (string, error)   { return s.session.SFTP.RealPath(name) }
func (s *sftpFS) ReadDir(name string) ([]os.FileInfo, error) {
	return s.session.SFTP.ReadDir(name)
}
func (s *sftpFS) Mkdir(name string) error                { return s.session.SFTP.Mkdir(name) }
func (s *sftpFS) Open(name string) (remoteFile, error)   { return s.session.SFTP.Open(name) }
func (s *sftpFS) Create(name string) (remoteFile, error) { return s.session.SFTP.Create(name) }
func (s *sftpFS) Rename(oldname, newname string) error {
	return s.session.SFTP.PosixRename(oldname, newname)
}
func (s *sftpFS) Remove(name string) error { return s.session.SFTP.Remove(name) }
func (s *sftpFS) RemoveDirectory(name string) error {
	return s.session.SFTP.RemoveDirectory(name)
}
func (s *sftpFS) Chmod(name string, mode os.FileMode) error {
	return s.session.SFTP.Chmod(name, mode)
}
func (s *sftpFS) Chtimes(name string, atime, mtime time.Time) error {
	return s.session.SFTP.Chtimes(name, atime, mtime)
}
func (s *sftpFS) Close() error { return s.session.Close() }

var _ remoteFS = (*sftpFS)(nil)
