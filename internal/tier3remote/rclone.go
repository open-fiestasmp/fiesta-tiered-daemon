package tier3remote

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tier3archive"
)

var ErrDisabled = errors.New("Tier 3 remote storage is disabled")

type Config struct {
	Enabled        bool   `json:"enabled"`
	RuntimeReady   bool   `json:"runtime_ready"`
	HardLimitBytes int64  `json:"hard_limit_bytes"`
	TPSLimit       int    `json:"tps_limit"`
	Transfers      int    `json:"transfers"`
	RclonePath     string `json:"rclone_binary"`
	ConfigPath     string `json:"rclone_config"`
	Prefix         string `json:"remote_prefix"`
}

type Runner interface {
	Run(context.Context, []string, io.Writer) error
}

type Store struct {
	config Config
	runner Runner
	mu     sync.Mutex
}

type Reference struct {
	Key           index.Key
	BundleSHA256  string
	ArchiveSHA256 string
	ArchiveBytes  int64
	RemotePath    string
}

type Fetched struct {
	path string
}

type PreparedFetcher struct {
	Store        *Store
	ZstdBinary   string
	MinFreeBytes uint64
}

// Fetch returns a verified region bundle ready for guarded installation. It
// does not change the index or remove any Tier 2 copy.
func (f PreparedFetcher) Fetch(ctx context.Context, key index.Key, region index.Region, stagingDir string) (objectstore.Prepared, error) {
	if f.Store == nil || !filepath.IsAbs(f.ZstdBinary) || f.MinFreeBytes == 0 || region.Tier != index.Drive || region.Key != key ||
		(region.State != index.Cold && region.State != index.RecallingT1) || region.Pinned || !region.RemoteReady ||
		region.PendingReady || region.PendingBytes != 0 || region.PendingStoredSHA256 != "" || region.StoredBytes <= 0 ||
		!validHash(region.SHA256) || !validHash(region.StoredSHA256) {
		return objectstore.Prepared{}, errors.New("verified Tier 3 archive metadata and an absolute zstd binary are required")
	}
	ref := Reference{
		Key: key, BundleSHA256: strings.ToLower(region.SHA256), ArchiveSHA256: strings.ToLower(region.StoredSHA256),
		ArchiveBytes: region.StoredBytes, RemotePath: f.Store.objectPath(key, strings.ToLower(region.StoredSHA256)),
	}
	archive, err := f.Store.Fetch(ctx, ref, stagingDir)
	if err != nil {
		return objectstore.Prepared{}, err
	}
	prepared, unpackErr := tier3archive.Unpack(ctx, archive.Path(), stagingDir, f.ZstdBinary, key, ref.ArchiveSHA256, ref.BundleSHA256, f.MinFreeBytes)
	cleanupErr := archive.Cleanup()
	if unpackErr != nil || cleanupErr != nil {
		if prepared.Path != "" {
			cleanupErr = errors.Join(cleanupErr, prepared.Cleanup())
		}
		return objectstore.Prepared{}, errors.Join(unpackErr, cleanupErr)
	}
	return prepared, nil
}

func (f Fetched) Path() string { return f.path }

func (f Fetched) Cleanup() error {
	if f.path == "" {
		return nil
	}
	return os.Remove(f.path)
}

type Usage struct {
	PrefixBytes       int64
	AccountBytes      int64
	AccountQuotaBytes int64
	OtherBytes        int64
	MeasuredAt        time.Time
}

var remoteNamePattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

func New(config Config) (*Store, error) {
	return NewWithRunner(config, execRunner{binary: config.RclonePath})
}

func LoadConfig(name string) (Config, error) {
	if !filepath.IsAbs(name) {
		return Config{}, errors.New("Tier 3 config path must be absolute")
	}
	if err := secureConfigFile(name); err != nil {
		return Config{}, fmt.Errorf("Tier 3 config is unavailable or not private: %w", err)
	}
	data, err := os.ReadFile(name)
	if err != nil {
		return Config{}, err
	}
	var root struct {
		Tier3 json.RawMessage `json:"tier3"`
	}
	if err := json.Unmarshal(data, &root); err != nil || len(root.Tier3) == 0 {
		return Config{}, errors.New("Tier 3 config section is missing or invalid")
	}
	var config Config
	if err := json.Unmarshal(root.Tier3, &config); err != nil {
		return Config{}, errors.New("Tier 3 config section is invalid")
	}
	return config, nil
}

// NewWithRunner provides an injectable command boundary for offline tests.
// Production callers should use New so rclone's output is never logged.
func NewWithRunner(config Config, runner Runner) (*Store, error) {
	if !config.Enabled {
		return &Store{config: config, runner: runner}, nil
	}
	if !config.RuntimeReady {
		return nil, errors.New("Tier 3 cannot be enabled until its production runtime and recovery are marked ready")
	}
	if config.HardLimitBytes != index.Tier3HardLimit || config.TPSLimit != 3 || config.Transfers != 2 {
		return nil, errors.New("Tier 3 must use the 3 TB quota and the configured rclone transfer limits")
	}
	if runner == nil || !filepath.IsAbs(config.RclonePath) || !filepath.IsAbs(config.ConfigPath) {
		return nil, errors.New("enabled Tier 3 requires absolute rclone and config paths")
	}
	if !validRemotePrefix(config.Prefix) {
		return nil, errors.New("enabled Tier 3 requires a valid named rclone remote prefix")
	}
	if err := secureRegularFile(config.RclonePath, true); err != nil {
		return nil, fmt.Errorf("rclone executable is unavailable: %w", err)
	}
	if err := secureConfigFile(config.ConfigPath); err != nil {
		return nil, fmt.Errorf("rclone config is unavailable or not private: %w", err)
	}
	return &Store{config: config, runner: runner}, nil
}

func (s *Store) MeasureUsage(ctx context.Context) (Usage, error) {
	if err := s.enabled(); err != nil {
		return Usage{}, err
	}
	var prefix struct {
		Bytes    *int64 `json:"bytes"`
		Sizeless int64  `json:"sizeless"`
	}
	if err := s.runJSON(ctx, "measure Tier 3 prefix", &prefix, "size", s.config.Prefix, "--json"); err != nil {
		return Usage{}, err
	}
	if prefix.Bytes == nil || *prefix.Bytes < 0 || prefix.Sizeless != 0 {
		return Usage{}, errors.New("rclone returned an incomplete Tier 3 prefix measurement")
	}
	remote := strings.SplitN(s.config.Prefix, ":", 2)[0] + ":"
	var account struct {
		Total *int64 `json:"total"`
		Free  *int64 `json:"free"`
	}
	if err := s.runJSON(ctx, "measure Drive account quota", &account, "about", remote, "--json"); err != nil {
		return Usage{}, err
	}
	if account.Total == nil || account.Free == nil || *account.Total < index.Tier3HardLimit || *account.Free < 0 || *account.Free > *account.Total {
		return Usage{}, errors.New("rclone returned an invalid Drive quota measurement")
	}
	accountBytes := *account.Total - *account.Free
	if *prefix.Bytes > accountBytes {
		return Usage{}, errors.New("Tier 3 prefix usage exceeds the account usage measurement")
	}
	return Usage{PrefixBytes: *prefix.Bytes, AccountBytes: accountBytes, AccountQuotaBytes: *account.Total, OtherBytes: accountBytes - *prefix.Bytes, MeasuredAt: time.Now()}, nil
}

// Put publishes a content-addressed archive and reads it back before success.
// It never removes the Tier 2 source; callers must reserve quota before upload
// and keep that source until the index and startup recovery can commit Tier 3.
func (s *Store) Put(ctx context.Context, key index.Key, archive tier3archive.Archive) (Reference, error) {
	if err := s.enabled(); err != nil {
		return Reference{}, err
	}
	if !validKey(key) || archive.Manifest.Dimension != key.Dimension || archive.Manifest.RegionX != key.RegionX || archive.Manifest.RegionZ != key.RegionZ ||
		!validHash(archive.Manifest.BundleSHA256) || !validHash(archive.CompressedHash) || archive.CompressedSize <= 0 {
		return Reference{}, errors.New("archive identity, hash, or size is invalid")
	}
	info, hash, err := hashLocal(archive.Path)
	if err != nil {
		return Reference{}, err
	}
	if info.Size() != archive.CompressedSize || hash != strings.ToLower(archive.CompressedHash) {
		return Reference{}, errors.New("local Tier 3 archive does not match its verified metadata")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	final := s.objectPath(key, hash)
	parent := path.Dir(final)
	if err := s.run(ctx, "prepare Tier 3 object directory", nil, "mkdir", parent); err != nil {
		return Reference{}, err
	}
	items, err := s.listFiles(ctx, parent)
	if err != nil {
		return Reference{}, err
	}
	name := path.Base(final)
	count := countNamed(items, name)
	if count > 1 {
		return Reference{}, errors.New("duplicate Drive names exist for the content-addressed Tier 3 object")
	}
	if count == 1 {
		if err := s.verifyRemote(ctx, final, archive.CompressedSize, hash); err != nil {
			return Reference{}, fmt.Errorf("existing Tier 3 object does not match its content address: %w", err)
		}
		return Reference{Key: key, BundleSHA256: archive.Manifest.BundleSHA256, ArchiveSHA256: hash, ArchiveBytes: archive.CompressedSize, RemotePath: final}, nil
	}
	stageID, err := randomID()
	if err != nil {
		return Reference{}, err
	}
	stageDir := path.Join(s.config.Prefix, ".staging")
	if err := s.run(ctx, "prepare Tier 3 staging directory", nil, "mkdir", stageDir); err != nil {
		return Reference{}, err
	}
	stage := path.Join(stageDir, hash+"."+stageID+".part")
	if err := s.run(ctx, "stage Tier 3 archive", nil, "copyto", archive.Path, stage, "--ignore-times"); err != nil {
		return Reference{}, err
	}
	if err := s.verifyRemote(ctx, stage, archive.CompressedSize, hash); err != nil {
		return Reference{}, fmt.Errorf("staged Tier 3 archive verification failed: %w", err)
	}
	if err := s.run(ctx, "publish Tier 3 archive", nil, "moveto", stage, final, "--ignore-existing"); err != nil {
		return Reference{}, err
	}
	items, err = s.listFiles(ctx, parent)
	if err != nil {
		return Reference{}, err
	}
	if count := countNamed(items, name); count != 1 {
		return Reference{}, errors.New("Drive did not publish exactly one content-addressed Tier 3 object")
	}
	if err := s.verifyRemote(ctx, final, archive.CompressedSize, hash); err != nil {
		return Reference{}, fmt.Errorf("published Tier 3 archive verification failed: %w", err)
	}
	if err := s.cleanupStage(ctx, stage, archive.CompressedSize, hash); err != nil {
		return Reference{}, err
	}
	return Reference{Key: key, BundleSHA256: archive.Manifest.BundleSHA256, ArchiveSHA256: hash, ArchiveBytes: archive.CompressedSize, RemotePath: final}, nil
}

// Fetch downloads an archive to a private temporary file and checks its hash.
// The returned file is caller-owned; Unpack must still validate its contents.
func (s *Store) Fetch(ctx context.Context, ref Reference, stagingDir string) (Fetched, error) {
	if err := s.enabled(); err != nil {
		return Fetched{}, err
	}
	if !validReference(s.config.Prefix, ref) || !filepath.IsAbs(stagingDir) {
		return Fetched{}, errors.New("Tier 3 reference or absolute staging directory is invalid")
	}
	if err := secureStagingDirectory(stagingDir); err != nil {
		return Fetched{}, fmt.Errorf("Tier 3 restore staging directory is unavailable or not private: %w", err)
	}
	temp, err := os.CreateTemp(stagingDir, ".fiesta-tier3-fetch-*.tar.zst")
	if err != nil {
		return Fetched{}, err
	}
	name := temp.Name()
	keep := false
	defer func() {
		_ = temp.Close()
		if !keep {
			_ = os.Remove(name)
		}
	}()
	if err := temp.Chmod(0600); err != nil {
		return Fetched{}, err
	}
	if err := temp.Close(); err != nil {
		return Fetched{}, err
	}
	if err := s.run(ctx, "fetch Tier 3 archive", nil, "copyto", ref.RemotePath, name, "--ignore-times"); err != nil {
		return Fetched{}, err
	}
	if err := verifyFetched(name, ref.ArchiveBytes, ref.ArchiveSHA256); err != nil {
		return Fetched{}, err
	}
	keep = true
	return Fetched{path: name}, nil
}

// Verify checks the content-addressed archive used by an in-flight index row.
func (s *Store) Verify(ctx context.Context, key index.Key, bundleHash, archiveHash string, size int64) error {
	if err := s.enabled(); err != nil {
		return err
	}
	if !validKey(key) || !validHash(bundleHash) || !validHash(archiveHash) || size <= 0 {
		return errors.New("Tier 3 archive identity, hashes, and size are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	name := s.objectPath(key, strings.ToLower(archiveHash))
	files, err := s.listFiles(ctx, path.Dir(name))
	if err != nil {
		return err
	}
	if countNamed(files, path.Base(name)) != 1 {
		return errors.New("Tier 3 content-addressed archive is missing or duplicated")
	}
	return s.verifyRemote(ctx, name, size, strings.ToLower(archiveHash))
}

func (s *Store) verifyRemote(ctx context.Context, name string, size int64, expectedHash string) error {
	hasher := sha256.New()
	var count countWriter
	writer := io.MultiWriter(hasher, &count)
	if err := s.run(ctx, "read back Tier 3 object", writer, "cat", name); err != nil {
		return err
	}
	if count.n != size || hex.EncodeToString(hasher.Sum(nil)) != strings.ToLower(expectedHash) {
		return errors.New("remote object bytes do not match the trusted size and SHA-256")
	}
	return nil
}

func (s *Store) objectPath(key index.Key, archiveHash string) string {
	return path.Join(s.config.Prefix, "v1", key.Dimension, fmt.Sprintf("r.%d.%d", key.RegionX, key.RegionZ), archiveHash+".tar.zst")
}

func (s *Store) runJSON(ctx context.Context, label string, target any, args ...string) error {
	var output strings.Builder
	if err := s.run(ctx, label, &output, args...); err != nil {
		return err
	}
	if err := json.Unmarshal([]byte(output.String()), target); err != nil {
		return fmt.Errorf("%s returned invalid JSON", label)
	}
	return nil
}

func (s *Store) listFiles(ctx context.Context, remoteDir string) ([]remoteFile, error) {
	var files []remoteFile
	if err := s.runJSON(ctx, "list Tier 3 directory", &files, "lsjson", remoteDir, "--files-only", "--no-modtime", "--no-mimetype"); err != nil {
		return nil, err
	}
	return files, nil
}

func (s *Store) cleanupStage(ctx context.Context, stage string, size int64, hash string) error {
	directory := path.Dir(stage)
	name := path.Base(stage)
	files, err := s.listFiles(ctx, directory)
	if err != nil {
		return err
	}
	switch countNamed(files, name) {
	case 0:
		return nil
	case 1:
	default:
		return errors.New("duplicate staging object names prevent safe cleanup")
	}
	if err := s.verifyRemote(ctx, stage, size, hash); err != nil {
		return fmt.Errorf("staging object changed before cleanup: %w", err)
	}
	if err := s.run(ctx, "remove verified Tier 3 staging object", nil, "deletefile", stage, "--drive-use-trash=false"); err != nil {
		return err
	}
	files, err = s.listFiles(ctx, directory)
	if err != nil {
		return err
	}
	if countNamed(files, name) != 0 {
		return errors.New("verified Tier 3 staging object remains after cleanup")
	}
	return nil
}

func (s *Store) run(ctx context.Context, label string, stdout io.Writer, args ...string) error {
	full := []string{"--tpslimit", "3", "--transfers", "2", "--config", s.config.ConfigPath}
	full = append(full, args...)
	if err := s.runner.Run(ctx, full, stdout); err != nil {
		return fmt.Errorf("%s failed: %w", label, err)
	}
	return nil
}

func (s *Store) enabled() error {
	if s == nil || !s.config.Enabled || s.runner == nil {
		return ErrDisabled
	}
	return nil
}

type execRunner struct{ binary string }

func (r execRunner) Run(ctx context.Context, args []string, stdout io.Writer) error {
	cmd := exec.CommandContext(ctx, r.binary, args...)
	cmd.Stdout = stdout
	cmd.Stderr = io.Discard
	return cmd.Run()
}

type countWriter struct{ n int64 }

func (w *countWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	return len(p), nil
}

func hashLocal(name string) (os.FileInfo, string, error) {
	if !filepath.IsAbs(name) {
		return nil, "", errors.New("Tier 3 archive path must be absolute")
	}
	fd, err := syscall.Open(name, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, "", err
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, "", errors.New("Tier 3 archive must be a regular file")
	}
	hasher := sha256.New()
	if _, err := io.Copy(hasher, file); err != nil {
		return nil, "", err
	}
	return info, hex.EncodeToString(hasher.Sum(nil)), nil
}

func validReference(prefix string, ref Reference) bool {
	return validKey(ref.Key) && validHash(ref.BundleSHA256) && validHash(ref.ArchiveSHA256) && ref.ArchiveBytes > 0 &&
		ref.RemotePath == path.Join(prefix, "v1", ref.Key.Dimension, fmt.Sprintf("r.%d.%d", ref.Key.RegionX, ref.Key.RegionZ), strings.ToLower(ref.ArchiveSHA256)+".tar.zst")
}

type remoteFile struct {
	Name string `json:"Name"`
	Size int64  `json:"Size"`
}

func countNamed(files []remoteFile, name string) int {
	count := 0
	for _, file := range files {
		if file.Name == name {
			count++
		}
	}
	return count
}

func randomID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}

func validKey(key index.Key) bool {
	return (key.Dimension == "overworld" || key.Dimension == "nether" || key.Dimension == "end")
}

func validHash(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func validRemotePrefix(value string) bool {
	parts := strings.SplitN(value, ":", 2)
	if len(parts) != 2 || !remoteNamePattern.MatchString(parts[0]) || parts[1] == "" || strings.ContainsRune(parts[1], '\x00') || strings.Contains(parts[1], "\\") {
		return false
	}
	clean := path.Clean(parts[1])
	return clean != "." && clean != ".." && !strings.HasPrefix(clean, "../") && !strings.HasPrefix(clean, "/")
}

func secureRegularFile(name string, executable bool) error {
	info, err := os.Lstat(name)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || (executable && info.Mode().Perm()&0111 == 0) {
		return errors.New("path is not a suitable regular file")
	}
	if !executable && info.Mode().Perm()&0077 != 0 {
		return errors.New("config permissions must exclude group and other access")
	}
	return nil
}

func secureConfigFile(name string) error {
	if err := secureRegularFile(name, false); err != nil {
		return err
	}
	parent, err := os.Lstat(filepath.Dir(name))
	if err != nil {
		return err
	}
	if !parent.IsDir() || parent.Mode()&os.ModeSymlink != 0 || parent.Mode().Perm()&0022 != 0 {
		return errors.New("config directory must be real and not writable by group or other users")
	}
	return nil
}

func secureStagingDirectory(name string) error {
	info, err := os.Lstat(name)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return errors.New("staging directory must be a private real directory")
	}
	return nil
}

func verifyFetched(name string, expectedBytes int64, expectedHash string) error {
	fd, err := syscall.Open(name, syscall.O_RDWR|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return errors.New("downloaded Tier 3 archive must be a regular file")
	}
	if err := file.Chmod(0600); err != nil {
		return err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	hasher := sha256.New()
	count, err := io.Copy(hasher, file)
	if err != nil {
		return err
	}
	if count != expectedBytes || hex.EncodeToString(hasher.Sum(nil)) != strings.ToLower(expectedHash) {
		return errors.New("downloaded Tier 3 archive does not match the trusted index")
	}
	return file.Sync()
}
