package sftpstore

import (
	"context"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"golang.org/x/crypto/ssh"
)

//go:embed bundle_reader.py
var bundleReader string

type readBundle interface {
	io.Reader
	Close()
	Wait() error
}

type bundleStream struct {
	io.Reader
	session *ssh.Session
	client  *ssh.Client
	stop    func() bool
	cancel  context.CancelFunc
}

func openBundleStream(ctx context.Context, config sftptransport.Config, accountRoot string, limit int64, key index.Key) (*bundleStream, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	client, err := osquota.DialVerifiedSSH(ctx, config, accountRoot, limit)
	if err != nil {
		cancel()
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = client.Close() })
	session, err := client.NewSession()
	if err != nil {
		stop()
		cancel()
		_ = client.Close()
		return nil, err
	}
	reader, err := session.StdoutPipe()
	if err == nil {
		session.Stderr = io.Discard
		words := []string{"/usr/bin/python3", "-c", bundleReader, config.Root, key.Dimension,
			strconv.FormatInt(key.RegionX, 10), strconv.FormatInt(key.RegionZ, 10)}
		for i, word := range words {
			words[i] = "'" + strings.ReplaceAll(word, "'", "'\\''") + "'"
		}
		err = session.Start(strings.Join(words, " "))
	}
	if err != nil {
		stop()
		cancel()
		_ = session.Close()
		_ = client.Close()
		return nil, err
	}
	return &bundleStream{Reader: reader, session: session, client: client, stop: stop, cancel: cancel}, nil
}

func (s *bundleStream) Close() {
	s.stop()
	s.cancel()
	_ = s.client.Close()
	_ = s.session.Close()
}

func (s *bundleStream) Wait() error { return s.session.Wait() }

func readStreamManifest(source io.Reader, key index.Key) (objectstore.Manifest, error) {
	var header [4]byte
	if _, err := io.ReadFull(source, header[:]); err != nil {
		return objectstore.Manifest{}, fmt.Errorf("read bundle header: %w", err)
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > 4<<20 {
		return objectstore.Manifest{}, errors.New("invalid bundle manifest size")
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(source, data); err != nil {
		return objectstore.Manifest{}, fmt.Errorf("read bundle manifest: %w", err)
	}
	manifest, err := decodeManifest(data)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	if err := validateManifest(manifest, key); err != nil {
		return objectstore.Manifest{}, err
	}
	return manifest, nil
}

func downloadStream(ctx context.Context, source io.Reader, destination string, files []objectstore.File) error {
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		dir := path.Join(destination, file.Component)
		if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		name := path.Join(dir, file.Filename)
		output, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, os.FileMode(file.Mode&0777))
		if err != nil {
			return err
		}
		err = copyAndHash(ctx, output, io.LimitReader(source, file.RawBytes), file.RawBytes, file.SHA256)
		if err == nil {
			err = output.Sync()
		}
		err = errors.Join(err, output.Close())
		if err != nil {
			return fmt.Errorf("recall %s/%s: %w", file.Component, file.Filename, err)
		}
		if err := os.Chtimes(name, file.ModTime, file.ModTime); err != nil {
			return err
		}
	}
	var extra [1]byte
	if _, err := io.ReadFull(source, extra[:]); err != io.EOF {
		return errors.New("bundle stream has trailing data or failed to finish")
	}
	return ctx.Err()
}
