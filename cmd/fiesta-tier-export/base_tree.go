//go:build linux

package main

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func readBaseTree(path string) (map[string]string, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || err != nil || resolved != path {
		return nil, errors.New("base tree must be a clean absolute path without symlinks")
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Mode&0077 != 0 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 || st.Size > 128<<20 {
		return nil, errors.New("base tree must be a private owned regular file")
	}
	var base map[string]string
	decoder := json.NewDecoder(io.LimitReader(file, 128<<20))
	if err := decoder.Decode(&base); err != nil {
		return nil, err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return nil, errors.New("base tree contains trailing data")
	}
	return base, nil
}
