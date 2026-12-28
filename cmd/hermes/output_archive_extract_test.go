package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

type archiveExtractEntry struct {
	name string
	body []byte
	mode os.FileMode
	link string
	pax  map[string]string
}

func archiveExtractLimits() contracts.OutputArchiveLimits {
	return contracts.OutputArchiveLimits{SchemaVersion: 1, MaxArchiveBytes: 8 << 20, MaxExpandedBytes: 16 << 20, MaxEntries: 1000, TimeoutSeconds: 60}
}
func archiveExtractEntries(t *testing.T, env contracts.FiniteBundleEnvelope) []archiveExtractEntry {
	t.Helper()
	body, err := json.MarshalIndent(env, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("unchanged synthetic blob\n")
	return []archiveExtractEntry{
		{"work/compact/bundle.json", body, 0600, "", nil},
		{"work/compact/blobs/" + contracts.Hash(payload), payload, 0600, "", nil},
		{"work/compact/candidates/" + contracts.Hash([]byte("candidate")) + ".json", []byte("{\"inert\":true}\n"), 0600, "", nil},
		{"work/compact/finals/" + contracts.Hash([]byte("final")) + ".json", []byte("{\"inert\":true}\n"), 0600, "", nil},
		{"work/compact/pending/" + contracts.Hash([]byte("pending path")), []byte("retained partial"), 0600, "", nil},
		{"work/compact/.hermes-publication.lock", nil, 0600, "", nil},
		{"ignored.txt", []byte("ignored but fully validated"), 0600, "", nil},
	}
}
func archiveExtractZIP(t *testing.T, entries []archiveExtractEntry, method uint16) []byte {
	t.Helper()
	var body bytes.Buffer
	writer := zip.NewWriter(&body)
	for _, entry := range entries {
		header := &zip.FileHeader{Name: entry.name, Method: method}
		header.SetMode(entry.mode)
		if entry.mode.IsDir() {
			header.Method = zip.Store
		}
		file, err := writer.CreateHeader(header)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = file.Write(entry.body); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return body.Bytes()
}
func archiveExtractTAR(t *testing.T, entries []archiveExtractEntry) []byte {
	t.Helper()
	var body bytes.Buffer
	writer := tar.NewWriter(&body)
	for _, entry := range entries {
		header := &tar.Header{Name: entry.name, Mode: 0600, Size: int64(len(entry.body)), Typeflag: tar.TypeReg, PAXRecords: entry.pax}
		if entry.mode.IsDir() {
			header.Typeflag = tar.TypeDir
			header.Size = 0
			header.Mode = 0700
		}
		if entry.mode&os.ModeSymlink != 0 {
			header.Typeflag = tar.TypeSymlink
			header.Linkname = entry.link
			header.Size = 0
		}
		if entry.mode&os.ModeNamedPipe != 0 {
			header.Typeflag = tar.TypeFifo
			header.Size = 0
		}
		if err := writer.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if header.Size > 0 {
			if _, err := writer.Write(entry.body); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return body.Bytes()
}
func archiveExtractGzip(t *testing.T, body []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	if _, err := w.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}
func archiveExtractRun(t *testing.T, ctx context.Context, body []byte, env contracts.FiniteBundleEnvelope, limits contracts.OutputArchiveLimits) (outputArchiveExtraction, string, error) {
	t.Helper()
	return archiveExtractRunMemory(t, ctx, body, env, limits, 0)
}
func archiveExtractRunMemory(t *testing.T, ctx context.Context, body []byte, env contracts.FiniteBundleEnvelope, limits contracts.OutputArchiveLimits, version int) (outputArchiveExtraction, string, error) {
	t.Helper()
	dir := t.TempDir()
	rawPath := filepath.Join(dir, "archive")
	if err := os.WriteFile(rawPath, body, 0600); err != nil {
		t.Fatal(err)
	}
	raw, err := os.Open(rawPath)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	stagePath := filepath.Join(dir, "stage")
	if err = os.Mkdir(stagePath, 0700); err != nil {
		t.Fatal(err)
	}
	stage, err := os.OpenRoot(stagePath)
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Close()
	result, err := extractManagedOutputArchive(ctx, raw, env, "work/compact", version, limits, stage)
	return result, stagePath, err
}
func TestOutputArchiveExtractorPreservesCanonicalBytesAndChargesIgnoredEntries(t *testing.T) {
	for _, format := range []string{"zip", "tar", "tgz"} {
		t.Run(format, func(t *testing.T) {
			env := finiteCLIEnvelope(t)
			entries := archiveExtractEntries(t, env)
			// Explicit ancestor directories can follow their implicit children once.
			entries = append(entries, archiveExtractEntry{name: "work/compact/blobs/", mode: os.ModeDir | 0700})
			var body []byte
			switch format {
			case "zip":
				body = archiveExtractZIP(t, entries, zip.Deflate)
			case "tar":
				body = archiveExtractTAR(t, entries)
			case "tgz":
				body = archiveExtractGzip(t, archiveExtractTAR(t, entries))
			}
			result, stage, err := archiveExtractRun(t, context.Background(), body, env, archiveExtractLimits())
			if err != nil {
				t.Fatal(err)
			}
			if result.Entries != int64(len(entries)) {
				t.Fatal("ignored/directory entry not counted", result)
			}
			var logical int64
			for _, entry := range entries {
				logical += int64(len(entry.body))
				if entry.mode.IsDir() || !strings.HasPrefix(entry.name, "work/compact/") {
					continue
				}
				name := strings.TrimPrefix(entry.name, "work/compact/")
				got, err := os.ReadFile(filepath.Join(stage, name))
				if err != nil || !bytes.Equal(got, entry.body) {
					t.Fatal("canonical bytes changed", name, err)
				}
				info, err := os.Stat(filepath.Join(stage, name))
				if err != nil || info.Mode().Perm() != 0600 {
					t.Fatal("archive permissions restored", err)
				}
			}
			if format == "zip" && result.ExpandedBytes != logical {
				t.Fatal(result)
			}
			if format != "zip" && result.ExpandedBytes <= logical+1024 {
				t.Fatal("tar structural bytes uncharged", result)
			}
			if _, err := os.Stat(filepath.Join(stage, "ignored.txt")); !os.IsNotExist(err) {
				t.Fatal("outside subtree extracted", err)
			}
		})
	}
}

func TestOutputArchiveExtractorRejectsGlobalAndSelectedPathTypeCollisions(t *testing.T) {
	for _, mode := range []string{"absolute", "dotdot", "backslash", "control", "volume", "reserved", "trailing-dot", "symlink", "fifo", "duplicate", "parent-file", "parent-case", "case-file", "ack", "unknown", "unknown-dir", "lock", "blob-hash", "bundle-missing", "bundle-foreign", "bundle-secret"} {
		t.Run(mode, func(t *testing.T) {
			for _, format := range []string{"zip", "tar"} {
				t.Run(format, func(t *testing.T) {
					env := finiteCLIEnvelope(t)
					entries := archiveExtractEntries(t, env)
					extra := archiveExtractEntry{name: "ignored-extra", mode: 0600}
					switch mode {
					case "absolute":
						extra.name = "/outside"
					case "dotdot":
						extra.name = "outside/../escape"
					case "backslash":
						extra.name = "outside\\escape"
					case "control":
						extra.name = "outside\nname"
					case "volume":
						extra.name = "C:/outside"
					case "reserved":
						extra.name = "outside/NUL.txt"
					case "trailing-dot":
						extra.name = "outside/name."
					case "symlink":
						extra.mode = os.ModeSymlink | 0777
						extra.link = "/outside"
					case "fifo":
						extra.mode = os.ModeNamedPipe | 0600
					case "duplicate":
						extra = entries[0]
					case "parent-file":
						entries = append([]archiveExtractEntry{{name: "work", mode: 0600}}, entries...)
					case "parent-case":
						entries = append([]archiveExtractEntry{{name: "Work", mode: os.ModeDir | 0700}}, entries...)
					case "case-file":
						extra = entries[0]
						extra.name = "work/compact/BUNDLE.json"
					case "ack":
						extra.name = "work/compact/ack.json"
						extra.body = []byte("{}")
					case "unknown":
						extra.name = "work/compact/extra.txt"
					case "unknown-dir":
						extra.name = "work/compact/extra/"
						extra.mode = os.ModeDir | 0700
					case "lock":
						entries[5].body = []byte("not empty")
					case "blob-hash":
						entries[1].body = []byte("different bytes")
					case "bundle-missing":
						entries = entries[1:]
					case "bundle-foreign":
						other := env
						other.Bundle.BundleID = "other-original"
						other.BundleDigest, _ = contracts.Digest(other.Bundle)
						entries[0].body, _ = json.Marshal(other)
					case "bundle-secret":
						entries[0].body = []byte(`{"https://PRIVATE.invalid/capability":1}`)
					}
					entries = append(entries, extra)
					var body []byte
					if format == "zip" {
						body = archiveExtractZIP(t, entries, zip.Store)
					} else {
						body = archiveExtractTAR(t, entries)
					}
					_, _, err := archiveExtractRun(t, context.Background(), body, env, archiveExtractLimits())
					if err == nil {
						t.Fatal("unsafe/mismatched archive accepted")
					}
					if strings.Contains(err.Error(), "PRIVATE") {
						t.Fatal("untrusted metadata leaked through error")
					}
				})
			}
		})
	}
}

func TestOutputArchiveExtractorEnforcesActualGlobalLimitsAndCancellation(t *testing.T) {
	for _, mode := range []string{"compressed", "expanded-ignored", "entries-ignored", "context", "pax-expanded"} {
		t.Run(mode, func(t *testing.T) {
			env := finiteCLIEnvelope(t)
			entries := archiveExtractEntries(t, env)
			limits := archiveExtractLimits()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "expanded-ignored" {
				entries = append(entries, archiveExtractEntry{name: "ignored-large", body: bytes.Repeat([]byte("a"), 65536), mode: 0600})
				limits.MaxExpandedBytes = 32768
			}
			if mode == "entries-ignored" {
				limits.MaxEntries = int64(len(entries) - 1)
			}
			if mode == "context" {
				cancel()
			}
			if mode == "pax-expanded" {
				entries[len(entries)-1].pax = map[string]string{"comment": strings.Repeat("p", 8192)}
				limits.MaxExpandedBytes = 8192
			}
			var body []byte
			if mode == "pax-expanded" {
				body = archiveExtractTAR(t, entries)
			} else {
				body = archiveExtractZIP(t, entries, zip.Deflate)
			}
			if mode == "compressed" {
				limits.MaxArchiveBytes = int64(len(body) - 1)
			}
			_, _, err := archiveExtractRun(t, ctx, body, env, limits)
			if err == nil {
				t.Fatal("archive limit/cancellation ignored")
			}
			if mode == "context" && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}

func archiveExtractPAX(t *testing.T, key, value string) []byte {
	t.Helper()
	record := key + "=" + value + "\n"
	n := len(record) + 2
	for {
		encoded := fmt.Sprintf("%d %s", n, record)
		if len(encoded) == n {
			return []byte(encoded)
		}
		n = len(encoded)
	}
}
func archiveExtractRawTARHeader(t *testing.T, name string, size int64, kind byte) []byte {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	if err := w.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: size, Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	header := append([]byte(nil), b.Bytes()[:512]...)
	header[156] = kind
	for i := 148; i < 156; i++ {
		header[i] = ' '
	}
	sum := 0
	for _, v := range header {
		sum += int(v)
	}
	copy(header[148:156], []byte(fmt.Sprintf("%06o\x00 ", sum)))
	return header
}
func TestOutputArchiveExtractorSafePAXEffectiveNameIsOneLogicalEntry(t *testing.T) {
	env := finiteCLIEnvelope(t)
	payload, _ := json.MarshalIndent(env, "", " ")
	pax := archiveExtractPAX(t, "path", "work/compact/bundle.json")
	body := archiveExtractRawTARHeader(t, "metadata-only-name", int64(len(pax)), 'x')
	body = append(body, pax...)
	body = append(body, make([]byte, (512-len(pax)%512)%512)...)
	body = append(body, archiveExtractRawTARHeader(t, "placeholder", int64(len(payload)), tar.TypeReg)...)
	body = append(body, payload...)
	body = append(body, make([]byte, (512-len(payload)%512)%512+1024)...)
	limits := archiveExtractLimits()
	limits.MaxEntries = 1
	result, stage, err := archiveExtractRun(t, context.Background(), body, env, limits)
	if err != nil {
		t.Fatal(err)
	}
	if result.Entries != 1 || result.ExpandedBytes != int64(len(body)) {
		t.Fatal("PAX structure entry/byte accounting changed", result)
	}
	got, err := os.ReadFile(filepath.Join(stage, "bundle.json"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatal("effective path or original bytes changed", err)
	}
}

func TestOutputArchiveExtractorEffectivePAXNamesAndSparseRefusal(t *testing.T) {
	for _, mode := range []string{"path", "linkpath", "GNU.sparse.major", "SCHILY.realsize"} {
		t.Run(mode, func(t *testing.T) {
			env := finiteCLIEnvelope(t)
			entries := archiveExtractEntries(t, env)
			base := archiveExtractTAR(t, entries)
			value := "../outside"
			if mode == "GNU.sparse.major" {
				value = "9"
			}
			if mode == "SCHILY.realsize" {
				value = "999999999"
			}
			pax := archiveExtractPAX(t, mode, value)
			header := archiveExtractRawTARHeader(t, "pax", int64(len(pax)), 'x')
			body := append(header, pax...)
			body = append(body, make([]byte, (512-len(pax)%512)%512)...)
			body = append(body, base...)
			if _, _, err := archiveExtractRun(t, context.Background(), body, env, archiveExtractLimits()); err == nil {
				t.Fatal("unsafe effective PAX/sparse metadata accepted")
			}
		})
	}
}

func TestOutputArchiveExtractorRequiresCompleteTARAndSingleCompleteGzip(t *testing.T) {
	for _, mode := range []string{"no-terminal", "one-zero", "trailing-data", "misaligned-zero", "gzip-truncated", "gzip-checksum", "gzip-concat", "gzip-trailing"} {
		t.Run(mode, func(t *testing.T) {
			env := finiteCLIEnvelope(t)
			body := archiveExtractTAR(t, archiveExtractEntries(t, env))
			switch mode {
			case "no-terminal":
				body = body[:len(body)-1024]
			case "one-zero":
				body = body[:len(body)-512]
			case "trailing-data":
				body = append(body, []byte("junk")...)
			case "misaligned-zero":
				body = append(body, 0)
			default:
				body = archiveExtractGzip(t, body)
				switch mode {
				case "gzip-truncated":
					body = body[:len(body)-8]
				case "gzip-checksum":
					body[len(body)-8] ^= 1
				case "gzip-concat":
					body = append(body, archiveExtractGzip(t, nil)...)
				case "gzip-trailing":
					body = append(body, 1)
				}
			}
			if _, _, err := archiveExtractRun(t, context.Background(), body, env, archiveExtractLimits()); err == nil {
				t.Fatal("incomplete/trailing archive accepted")
			}
		})
	}
	// Aligned zero padding remains valid and consumes the expanded-byte budget.
	env := finiteCLIEnvelope(t)
	body := append(archiveExtractTAR(t, archiveExtractEntries(t, env)), make([]byte, 512)...)
	if _, _, err := archiveExtractRun(t, context.Background(), body, env, archiveExtractLimits()); err != nil {
		t.Fatal(err)
	}
}

func archiveExtractCentral(body []byte) int {
	footer := len(body) - 22
	return int(binary.LittleEndian.Uint32(body[footer+16:]))
}
func TestOutputArchiveExtractorZIPDirectoryAndLocalBounds(t *testing.T) {
	for _, mode := range []string{"false-small-count", "false-large-count", "trailing", "self-extract", "multidisk", "encrypted", "compression", "local-name", "local-flags", "overlap", "crc-ignored", "truncated"} {
		t.Run(mode, func(t *testing.T) {
			env := finiteCLIEnvelope(t)
			entries := archiveExtractEntries(t, env)
			body := append([]byte(nil), archiveExtractZIP(t, entries, zip.Store)...)
			footer := len(body) - 22
			central := archiveExtractCentral(body)
			switch mode {
			case "false-small-count":
				binary.LittleEndian.PutUint16(body[footer+8:], 1)
				binary.LittleEndian.PutUint16(body[footer+10:], 1)
			case "false-large-count":
				binary.LittleEndian.PutUint16(body[footer+8:], 60000)
				binary.LittleEndian.PutUint16(body[footer+10:], 60000)
			case "trailing":
				body = append(body, 1)
			case "self-extract":
				body = append([]byte("executable prefix"), body...)
			case "multidisk":
				binary.LittleEndian.PutUint16(body[footer+4:], 1)
			case "encrypted":
				body[central+8] |= 1
				body[6] |= 1
			case "compression":
				binary.LittleEndian.PutUint16(body[central+10:], 99)
				binary.LittleEndian.PutUint16(body[8:], 99)
			case "local-name":
				body[30] ^= 1
			case "local-flags":
				body[6] ^= 2
			case "overlap":
				binary.LittleEndian.PutUint32(body[central+20:], binary.LittleEndian.Uint32(body[central+20:])+64)
			case "crc-ignored": // Corrupt only ignored bytes; canonical selection must not skip its CRC.
				reader, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
				if err != nil {
					t.Fatal(err)
				}
				for _, file := range reader.File {
					if file.Name == "ignored.txt" {
						offset, err := file.DataOffset()
						if err != nil {
							t.Fatal(err)
						}
						body[offset] ^= 1
					}
				}
			case "truncated":
				body = body[:len(body)-1]
			}
			if _, _, err := archiveExtractRun(t, context.Background(), body, env, archiveExtractLimits()); err == nil {
				t.Fatal("malformed ZIP accepted")
			}
		})
	}
}

func archiveExtractZIP64(t *testing.T, body []byte) []byte {
	t.Helper()
	position := len(body) - 22
	old := body[position:]
	offset := binary.LittleEndian.Uint32(old[16:])
	length := binary.LittleEndian.Uint32(old[12:])
	count := binary.LittleEndian.Uint16(old[10:])
	record := make([]byte, 56)
	binary.LittleEndian.PutUint32(record, 0x06064b50)
	binary.LittleEndian.PutUint64(record[4:], 44)
	binary.LittleEndian.PutUint16(record[12:], 45)
	binary.LittleEndian.PutUint16(record[14:], 45)
	binary.LittleEndian.PutUint64(record[24:], uint64(count))
	binary.LittleEndian.PutUint64(record[32:], uint64(count))
	binary.LittleEndian.PutUint64(record[40:], uint64(length))
	binary.LittleEndian.PutUint64(record[48:], uint64(offset))
	locator := make([]byte, 20)
	binary.LittleEndian.PutUint32(locator, 0x07064b50)
	binary.LittleEndian.PutUint64(locator[8:], uint64(position))
	binary.LittleEndian.PutUint32(locator[16:], 1)
	footer := append([]byte(nil), old...)
	binary.LittleEndian.PutUint16(footer[8:], 0xffff)
	binary.LittleEndian.PutUint16(footer[10:], 0xffff)
	binary.LittleEndian.PutUint32(footer[12:], 0xffffffff)
	binary.LittleEndian.PutUint32(footer[16:], 0xffffffff)
	out := append([]byte(nil), body[:position]...)
	out = append(out, record...)
	out = append(out, locator...)
	return append(out, footer...)
}
func TestOutputArchiveExtractorSmallZIP64EntrySizesAndOffsets(t *testing.T) {
	env := finiteCLIEnvelope(t)
	entries := archiveExtractEntries(t, env)
	var local, central bytes.Buffer
	for _, entry := range entries {
		name := []byte(entry.name)
		size := uint64(len(entry.body))
		offset := uint64(local.Len())
		checksum := crc32.ChecksumIEEE(entry.body)
		extra := make([]byte, 20)
		binary.LittleEndian.PutUint16(extra, 1)
		binary.LittleEndian.PutUint16(extra[2:], 16)
		binary.LittleEndian.PutUint64(extra[4:], size)
		binary.LittleEndian.PutUint64(extra[12:], size)
		header := make([]byte, 30)
		binary.LittleEndian.PutUint32(header, 0x04034b50)
		binary.LittleEndian.PutUint16(header[4:], 45)
		binary.LittleEndian.PutUint32(header[14:], checksum)
		binary.LittleEndian.PutUint32(header[18:], 0xffffffff)
		binary.LittleEndian.PutUint32(header[22:], 0xffffffff)
		binary.LittleEndian.PutUint16(header[26:], uint16(len(name)))
		binary.LittleEndian.PutUint16(header[28:], uint16(len(extra)))
		local.Write(header)
		local.Write(name)
		local.Write(extra)
		local.Write(entry.body)
		extra = append(extra, make([]byte, 8)...)
		binary.LittleEndian.PutUint16(extra[2:], 24)
		binary.LittleEndian.PutUint64(extra[20:], offset)
		header = make([]byte, 46)
		binary.LittleEndian.PutUint32(header, 0x02014b50)
		binary.LittleEndian.PutUint16(header[4:], 3<<8|45)
		binary.LittleEndian.PutUint16(header[6:], 45)
		binary.LittleEndian.PutUint32(header[16:], checksum)
		binary.LittleEndian.PutUint32(header[20:], 0xffffffff)
		binary.LittleEndian.PutUint32(header[24:], 0xffffffff)
		binary.LittleEndian.PutUint16(header[28:], uint16(len(name)))
		binary.LittleEndian.PutUint16(header[30:], uint16(len(extra)))
		binary.LittleEndian.PutUint32(header[38:], 0100600<<16)
		binary.LittleEndian.PutUint32(header[42:], 0xffffffff)
		central.Write(header)
		central.Write(name)
		central.Write(extra)
	}
	footer := make([]byte, 22)
	binary.LittleEndian.PutUint32(footer, 0x06054b50)
	binary.LittleEndian.PutUint16(footer[8:], uint16(len(entries)))
	binary.LittleEndian.PutUint16(footer[10:], uint16(len(entries)))
	binary.LittleEndian.PutUint32(footer[12:], uint32(central.Len()))
	binary.LittleEndian.PutUint32(footer[16:], uint32(local.Len()))
	body := append(local.Bytes(), central.Bytes()...)
	body = append(body, footer...)
	body = archiveExtractZIP64(t, body)
	limits := archiveExtractLimits()
	limits.MaxArchiveBytes = 1 << 34
	limits.MaxExpandedBytes = 1 << 34
	if _, _, err := archiveExtractRun(t, context.Background(), body, env, limits); err != nil {
		t.Fatal("small ZIP64 entry rejected", err)
	}
}

func TestOutputArchiveExtractorSmallZIP64AndManySharedBlobReferences(t *testing.T) {
	env := finiteCLIEnvelope(t)
	entries := archiveExtractEntries(t, env)[:1]
	var files []contracts.ResultFile
	for i := 0; i < 300; i++ {
		body := []byte(fmt.Sprintf("shared synthetic output %d", i))
		artifact := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/octet-stream"}
		files = append(files, contracts.ResultFile{Path: fmt.Sprintf("output-%03d", i), Artifact: artifact})
		entries = append(entries, archiveExtractEntry{name: "work/compact/blobs/" + artifact.Digest, body: body, mode: 0600})
	}
	for _, member := range env.Bundle.Members {
		unit := member.Work.Units[0]
		candidate := contracts.Candidate{SchemaVersion: 1, UnitID: unit.UnitID, SpecDigest: unit.SpecDigest, AssignmentID: member.Work.Assignment.AssignmentID, AttemptID: "original-attempt", Outcome: "ok", Files: files}
		if err := candidate.Validate(); err != nil {
			t.Fatal(err)
		}
		digest, _ := contracts.Digest(candidate)
		report := contracts.CandidateReport{Receipt: contracts.Receipt{SchemaVersion: 1, RequestID: "original-report", AssignmentID: candidate.AssignmentID, WorkerID: env.Bundle.WorkerID, SessionID: env.Bundle.SessionID}, Candidate: candidate}
		body, _ := json.Marshal(report)
		entries = append(entries, archiveExtractEntry{name: "work/compact/candidates/" + digest + ".json", body: body, mode: 0600})
	}
	body := archiveExtractZIP64(t, archiveExtractZIP(t, entries, zip.Deflate))
	limits := archiveExtractLimits()
	limits.MaxArchiveBytes = 1 << 34
	limits.MaxExpandedBytes = 1 << 34
	result, stage, err := archiveExtractRun(t, context.Background(), body, env, limits)
	if err != nil {
		t.Fatal(err)
	}
	if result.Entries != 303 {
		t.Fatal("unexpected fixed small-file ceiling", result)
	}
	for _, file := range files {
		got, err := os.ReadFile(filepath.Join(stage, "blobs", file.Artifact.Digest))
		if err != nil || contracts.Hash(got) != file.Artifact.Digest {
			t.Fatal("shared output lost", err)
		}
	}
	limits.MaxEntries = 302
	if _, _, err = archiveExtractRun(t, context.Background(), body, env, limits); err == nil {
		t.Fatal("actual directory walk trusted ZIP64 count instead of explicit entry bound")
	}
}
