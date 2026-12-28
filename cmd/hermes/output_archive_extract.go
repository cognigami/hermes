package main

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"hermes/internal/contracts"
)

type outputArchiveExtraction struct {
	ExpandedBytes int64
	Entries       int64
}

var errOutputArchive = errors.New("invalid, unsupported or over-limit output archive")

type outputArchivePath struct {
	name                string
	directory, explicit bool
}
type outputArchiveExtractor struct {
	ctx           context.Context
	stage         *os.Root
	prefix        string
	memoryVersion int
	limits        contracts.OutputArchiveLimits
	result        outputArchiveExtraction
	paths         map[string]outputArchivePath
	directories   map[string]bool
	bundle        bool
}

// No archive path is normalized into another identity. Directory trailing '/'
// is syntax only; file names, case and all canonical payload bytes are retained.
func outputArchiveName(name string, directory bool) (string, error) {
	if directory && strings.HasSuffix(name, "/") {
		name = strings.TrimSuffix(name, "/")
	}
	if !utf8.ValidString(name) || !contracts.ValidPath(name) {
		return "", errOutputArchive
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return "", errOutputArchive
		}
	}
	for _, component := range strings.Split(name, "/") {
		if len(component) > 255 || strings.Contains(component, ":") || strings.HasSuffix(component, ".") || strings.HasSuffix(component, " ") {
			return "", errOutputArchive
		}
		base := strings.ToUpper(strings.SplitN(component, ".", 2)[0])
		if base == "CON" || base == "PRN" || base == "AUX" || base == "NUL" || len(base) == 4 && (strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT")) && base[3] >= '1' && base[3] <= '9' {
			return "", errOutputArchive
		}
	}
	return name, nil
}
func outputArchiveCaseKey(name string) string {
	return strings.Map(func(r rune) rune {
		key := r
		for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
			if next < key {
				key = next
			}
		}
		return key
	}, name)
}
func (x *outputArchiveExtractor) register(name string, directory bool) error {
	parts := strings.Split(name, "/")
	for i := range parts {
		current := strings.Join(parts[:i+1], "/")
		key := outputArchiveCaseKey(current)
		last := i == len(parts)-1
		if prior, ok := x.paths[key]; ok {
			if prior.name != current || !prior.directory || last && (!directory || prior.explicit) {
				return errOutputArchive
			}
			if last {
				prior.explicit = true
				x.paths[key] = prior
			}
		} else {
			x.paths[key] = outputArchivePath{current, !last || directory, last}
		}
	}
	return nil
}
func outputArchiveDigest(s string) bool {
	if len(s) != 64 || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}
func (x *outputArchiveExtractor) selected(name string, directory bool, size int64) (string, error) {
	if name == x.prefix || strings.HasPrefix(x.prefix, name+"/") {
		if !directory {
			return "", errOutputArchive
		}
		return "", nil
	}
	if !strings.HasPrefix(name, x.prefix+"/") {
		return "", nil
	}
	relative := strings.TrimPrefix(name, x.prefix+"/")
	if directory {
		if relative != "blobs" && relative != "candidates" && relative != "finals" && relative != "pending" && !(relative == "diagnostics" && x.memoryVersion == contracts.MemoryDiagnosticsVersion) {
			return "", errOutputArchive
		}
		return relative, nil
	}
	if relative == contracts.MemoryDiagnosticsPath && x.memoryVersion == contracts.MemoryDiagnosticsVersion {
		if size > contracts.MaxMemoryDiagnosticsBytes {
			return "", errOutputArchive
		}
		return relative, nil
	}
	if relative == "bundle.json" {
		if size > contracts.MaxMetadataBytes {
			return "", errOutputArchive
		}
		return relative, nil
	}
	if relative == ".hermes-publication.lock" {
		if size != 0 {
			return "", errOutputArchive
		}
		return relative, nil
	}
	kind, base, ok := strings.Cut(relative, "/")
	if !ok || strings.Contains(base, "/") {
		return "", errOutputArchive
	}
	switch kind {
	case "blobs", "pending":
		if !outputArchiveDigest(base) {
			return "", errOutputArchive
		}
	case "candidates", "finals":
		if !strings.HasSuffix(base, ".json") || !outputArchiveDigest(strings.TrimSuffix(base, ".json")) || size > contracts.MaxMetadataBytes {
			return "", errOutputArchive
		}
	default:
		return "", errOutputArchive
	}
	return relative, nil
}
func (x *outputArchiveExtractor) mkdir(name string) error {
	if name == "." {
		return nil
	}
	parts := strings.Split(name, "/")
	for i := range parts {
		current := strings.Join(parts[:i+1], "/")
		if x.directories[current] {
			continue
		}
		if err := x.stage.Mkdir(current, 0700); err != nil {
			return err
		}
		x.directories[current] = true
	}
	return nil
}
func (x *outputArchiveExtractor) consume(relative string, directory bool, size int64, reader io.Reader) error {
	if directory {
		if relative != "" {
			if err := x.mkdir(relative); err != nil {
				return err
			}
		}
		var probe [1]byte
		if n, err := reader.Read(probe[:]); n != 0 || err != io.EOF {
			return errors.Join(errOutputArchive, err)
		}
		return nil
	}
	var file *os.File
	var err error
	var destination io.Writer = io.Discard
	if relative != "" {
		if err = x.mkdir(path.Dir(relative)); err != nil {
			return err
		}
		file, err = x.stage.OpenFile(relative, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		destination = file
	}
	hasher := sha256.New()
	if strings.HasPrefix(relative, "blobs/") {
		destination = io.MultiWriter(destination, hasher)
	}
	buffer := make([]byte, 64<<10)
	var total int64
	for {
		if err = x.ctx.Err(); err != nil {
			break
		}
		n, readErr := reader.Read(buffer)
		if n > 0 {
			if int64(n) > size-total {
				err = errors.Join(errOutputArchive, readErr)
				break
			}
			var written int
			written, err = destination.Write(buffer[:n])
			total += int64(written)
			if err != nil {
				err = errors.Join(err, readErr)
				break
			}
			if written != n {
				err = errors.Join(io.ErrShortWrite, readErr)
				break
			}
		}
		if readErr != nil {
			err = readErr
			if err == io.EOF && total == size {
				err = nil
			}
			break
		}
	}
	if err == nil && total != size {
		err = io.ErrUnexpectedEOF
	}
	if err == nil && strings.HasPrefix(relative, "blobs/") && hex.EncodeToString(hasher.Sum(nil)) != strings.TrimPrefix(relative, "blobs/") {
		err = errOutputArchive
	}
	if file != nil {
		if err == nil {
			err = file.Sync()
		}
		err = errors.Join(err, file.Close())
	}
	if err == nil && relative == "bundle.json" {
		x.bundle = true
	}
	return err
}

type outputArchiveCountReader struct {
	ctx     context.Context
	reader  io.Reader
	used    *int64
	maximum int64
}

func (r outputArchiveCountReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	remaining := r.maximum - *r.used
	if remaining < 0 {
		return 0, errOutputArchive
	}
	if int64(len(p)) > remaining+1 {
		p = p[:remaining+1]
	}
	n, err := r.reader.Read(p)
	*r.used += int64(n)
	if *r.used > r.maximum {
		return n, errOutputArchive
	}
	return n, err
}

func extractManagedOutputArchive(ctx context.Context, raw *os.File, expected contracts.FiniteBundleEnvelope, prefix string, memoryVersion int, limits contracts.OutputArchiveLimits, stage *os.Root) (outputArchiveExtraction, error) {
	x := outputArchiveExtractor{ctx: ctx, stage: stage, prefix: prefix, memoryVersion: memoryVersion, limits: limits, paths: map[string]outputArchivePath{}, directories: map[string]bool{}}
	if memoryVersion != 0 && memoryVersion != contracts.MemoryDiagnosticsVersion {
		return x.result, errOutputArchive
	}
	if err := limits.Validate(); err != nil {
		return x.result, err
	}
	if err := expected.Validate(); err != nil {
		return x.result, err
	}
	if name, err := outputArchiveName(prefix, false); err != nil || name != prefix {
		return x.result, errOutputArchive
	}
	info, err := raw.Stat()
	if err != nil {
		return x.result, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() < 1 || info.Size() > limits.MaxArchiveBytes {
		return x.result, errOutputArchive
	}
	dir, err := stage.Open(".")
	if err != nil {
		return x.result, err
	}
	stat, statErr := dir.Stat()
	entries, readErr := dir.ReadDir(1)
	closeErr := dir.Close()
	if err = errors.Join(statErr, closeErr); err != nil {
		return x.result, err
	}
	if !stat.IsDir() || stat.Mode().Perm()&0077 != 0 || len(entries) != 0 || readErr != io.EOF {
		return x.result, errOutputArchive
	}
	if err = ctx.Err(); err != nil {
		return x.result, err
	}
	var magic [4]byte
	_, _ = raw.ReadAt(magic[:], 0)
	if bytes.Equal(magic[:], []byte{'P', 'K', 3, 4}) || bytes.Equal(magic[:], []byte{'P', 'K', 5, 6}) {
		err = x.extractZIP(raw, info.Size())
	} else {
		if _, err = raw.Seek(0, io.SeekStart); err != nil {
			return x.result, err
		}
		if magic[0] == 0x1f && magic[1] == 0x8b {
			buffer := bufio.NewReader(raw)
			var compressed *gzip.Reader
			compressed, err = gzip.NewReader(buffer)
			if err == nil {
				compressed.Multistream(false)
				err = x.extractTAR(compressed)
				err = errors.Join(err, compressed.Close())
				if err == nil {
					if _, tailErr := buffer.ReadByte(); tailErr != io.EOF {
						if tailErr == nil {
							tailErr = errOutputArchive
						}
						err = tailErr
					}
				}
			}
		} else {
			err = x.extractTAR(raw)
		}
	}
	if err != nil {
		return x.result, err
	}
	if err = ctx.Err(); err != nil {
		return x.result, err
	}
	if !x.bundle {
		return x.result, errOutputArchive
	}
	bundleFile, err := stage.Open("bundle.json")
	if err != nil {
		return x.result, err
	}
	var original contracts.FiniteBundleEnvelope
	err = contracts.Decode(bundleFile, &original)
	closeErr = bundleFile.Close()
	if err != nil {
		return x.result, errors.Join(errOutputArchive, closeErr)
	}
	if closeErr != nil {
		return x.result, closeErr
	}
	if err = original.Validate(); err != nil {
		return x.result, errOutputArchive
	}
	want, _ := json.Marshal(expected)
	got, _ := json.Marshal(original)
	if !bytes.Equal(want, got) {
		return x.result, errOutputArchive
	}
	for name := range x.directories {
		file, e := stage.Open(name)
		if e != nil {
			return x.result, e
		}
		e = errors.Join(file.Sync(), file.Close())
		if e != nil {
			return x.result, e
		}
	}
	file, err := stage.Open(".")
	if err != nil {
		return x.result, err
	}
	err = errors.Join(file.Sync(), file.Close())
	return x.result, err
}

func (x *outputArchiveExtractor) extractTAR(input io.Reader) error {
	decoded := outputArchiveCountReader{x.ctx, input, &x.result.ExpandedBytes, x.limits.MaxExpandedBytes}
	reader := tar.NewReader(decoded)
	var lastSize int64
	for {
		before := x.result.ExpandedBytes
		header, err := reader.Next()
		if err == io.EOF {
			padding := (512 - lastSize%512) % 512
			if x.result.ExpandedBytes-before != padding+1024 {
				return errOutputArchive
			}
			var tail int64
			buffer := make([]byte, 4096)
			for {
				n, e := decoded.Read(buffer)
				for _, b := range buffer[:n] {
					if b != 0 {
						return errOutputArchive
					}
				}
				tail += int64(n)
				if e != nil {
					if e != io.EOF {
						return e
					}
					break
				}
			}
			if tail%512 != 0 {
				return errOutputArchive
			}
			return nil
		}
		if err != nil {
			return err
		}
		if header.Size < 0 || header.Typeflag != tar.TypeReg && header.Typeflag != tar.TypeDir || header.Linkname != "" {
			return errOutputArchive
		}
		for key := range header.PAXRecords {
			if strings.HasPrefix(key, "GNU.sparse") || strings.EqualFold(key, "SCHILY.realsize") || strings.EqualFold(key, "SCHILY.filetype") {
				return errOutputArchive
			}
		}
		directory := header.Typeflag == tar.TypeDir
		if directory && header.Size != 0 {
			return errOutputArchive
		}
		name, err := outputArchiveName(header.Name, directory)
		if err != nil {
			return err
		}
		if err = x.register(name, directory); err != nil {
			return err
		}
		x.result.Entries++
		if x.result.Entries > x.limits.MaxEntries {
			return errOutputArchive
		}
		relative, err := x.selected(name, directory, header.Size)
		if err != nil {
			return err
		}
		if err = x.consume(relative, directory, header.Size, reader); err != nil {
			return err
		}
		lastSize = header.Size
	}
}

type outputZIPEntry struct {
	name                               string
	directory                          bool
	flags, method, version             uint16
	crc                                uint32
	size, compressed, local, data, end int64
	zip64                              bool
}

func archiveRegion(offset, length, end int64) bool {
	return offset >= 0 && length >= 0 && offset <= end && length <= end-offset
}
func archiveReadAt(raw *os.File, offset int64, count int, end int64) ([]byte, error) {
	if !archiveRegion(offset, int64(count), end) {
		return nil, errOutputArchive
	}
	body := make([]byte, count)
	_, err := raw.ReadAt(body, offset)
	return body, err
}
func archiveInt(v uint64) (int64, error) {
	if v > math.MaxInt64 {
		return 0, errOutputArchive
	}
	return int64(v), nil
}

// Walk the actual central directory before allocating per-file decoders; footer
// counts alone are not trusted. Also prove exact local/data/descriptor coverage.
func (x *outputArchiveExtractor) zipDirectory(raw *os.File, size int64) ([]outputZIPEntry, error) {
	start := size - int64(22+65535)
	if start < 0 {
		start = 0
	}
	tail, err := archiveReadAt(raw, start, int(size-start), size)
	if err != nil {
		return nil, err
	}
	position := -1
	for i := len(tail) - 22; i >= 0; i-- {
		if binary.LittleEndian.Uint32(tail[i:]) == 0x06054b50 && i+22+int(binary.LittleEndian.Uint16(tail[i+20:])) == len(tail) {
			position = i
			break
		}
	}
	if position < 0 {
		return nil, errOutputArchive
	}
	eocd := tail[position:]
	end := start + int64(position)
	if binary.LittleEndian.Uint16(eocd[4:]) != 0 || binary.LittleEndian.Uint16(eocd[6:]) != 0 {
		return nil, errOutputArchive
	}
	count16, diskCount := binary.LittleEndian.Uint16(eocd[10:]), binary.LittleEndian.Uint16(eocd[8:])
	length32, offset32 := binary.LittleEndian.Uint32(eocd[12:]), binary.LittleEndian.Uint32(eocd[16:])
	count, length, offset := int64(count16), int64(length32), int64(offset32)
	zip64 := count16 == math.MaxUint16 || diskCount == math.MaxUint16 || length32 == math.MaxUint32 || offset32 == math.MaxUint32
	if end >= 20 {
		locator, e := archiveReadAt(raw, end-20, 20, size)
		if e != nil {
			return nil, e
		}
		if binary.LittleEndian.Uint32(locator) == 0x07064b50 {
			zip64 = true
		}
	}
	if zip64 {
		locator, e := archiveReadAt(raw, end-20, 20, size)
		if e != nil {
			return nil, e
		}
		if binary.LittleEndian.Uint32(locator) != 0x07064b50 || binary.LittleEndian.Uint32(locator[4:]) != 0 || binary.LittleEndian.Uint32(locator[16:]) != 1 {
			return nil, errOutputArchive
		}
		at, e := archiveInt(binary.LittleEndian.Uint64(locator[8:]))
		if e != nil {
			return nil, e
		}
		header, e := archiveReadAt(raw, at, 56, size)
		if e != nil {
			return nil, e
		}
		if binary.LittleEndian.Uint32(header) != 0x06064b50 || binary.LittleEndian.Uint64(header[4:]) != 44 || binary.LittleEndian.Uint16(header[14:]) != 45 || at+56 != end-20 || binary.LittleEndian.Uint32(header[16:]) != 0 || binary.LittleEndian.Uint32(header[20:]) != 0 || binary.LittleEndian.Uint64(header[24:]) != binary.LittleEndian.Uint64(header[32:]) {
			return nil, errOutputArchive
		}
		count, e = archiveInt(binary.LittleEndian.Uint64(header[32:]))
		if e != nil {
			return nil, e
		}
		length, e = archiveInt(binary.LittleEndian.Uint64(header[40:]))
		if e != nil {
			return nil, e
		}
		offset, e = archiveInt(binary.LittleEndian.Uint64(header[48:]))
		if e != nil {
			return nil, e
		}
		if count16 != math.MaxUint16 && int64(count16) != count || diskCount != math.MaxUint16 && int64(diskCount) != count || length32 != math.MaxUint32 && int64(length32) != length || offset32 != math.MaxUint32 && int64(offset32) != offset {
			return nil, errOutputArchive
		}
		end = at
	} else if count16 != diskCount {
		return nil, errOutputArchive
	}
	if count < 1 || count > x.limits.MaxEntries || !archiveRegion(offset, length, end) || offset+length != end {
		return nil, errOutputArchive
	}
	var entries []outputZIPEntry
	cursor := offset
	var declared int64
	for cursor < end {
		if err = x.ctx.Err(); err != nil {
			return nil, err
		}
		if int64(len(entries)) >= x.limits.MaxEntries {
			return nil, errOutputArchive
		}
		header, e := archiveReadAt(raw, cursor, 46, end)
		if e != nil {
			return nil, e
		}
		if binary.LittleEndian.Uint32(header) != 0x02014b50 {
			return nil, errOutputArchive
		}
		nameLength, extraLength, commentLength := int(binary.LittleEndian.Uint16(header[28:])), int(binary.LittleEndian.Uint16(header[30:])), int(binary.LittleEndian.Uint16(header[32:]))
		if nameLength < 1 || nameLength > 4096 || !archiveRegion(cursor+46, int64(nameLength+extraLength+commentLength), end) {
			return nil, errOutputArchive
		}
		nameBytes, e := archiveReadAt(raw, cursor+46, nameLength, end)
		if e != nil {
			return nil, e
		}
		extra, e := archiveReadAt(raw, cursor+46+int64(nameLength), extraLength, end)
		if e != nil {
			return nil, e
		}
		entry := outputZIPEntry{flags: binary.LittleEndian.Uint16(header[8:]), method: binary.LittleEndian.Uint16(header[10:]), version: binary.LittleEndian.Uint16(header[6:]), crc: binary.LittleEndian.Uint32(header[16:]), compressed: int64(binary.LittleEndian.Uint32(header[20:])), size: int64(binary.LittleEndian.Uint32(header[24:])), local: int64(binary.LittleEndian.Uint32(header[42:]))}
		creator := binary.LittleEndian.Uint16(header[4:])
		system := creator >> 8
		if system != 0 && system != 3 && system != 10 && system != 14 && system != 19 || binary.LittleEndian.Uint16(header[6:]) > 45 || entry.flags & ^uint16(0x080e) != 0 || entry.method != zip.Store && entry.method != zip.Deflate || entry.method == zip.Store && entry.flags&6 != 0 {
			return nil, errOutputArchive
		}
		disk := uint64(binary.LittleEndian.Uint16(header[34:]))
		values := []uint64{uint64(entry.size), uint64(entry.compressed), uint64(entry.local), disk}
		needs := []bool{entry.size == math.MaxUint32, entry.compressed == math.MaxUint32, entry.local == math.MaxUint32, disk == math.MaxUint16}
		if e = archiveZIP64Extra(extra, values, needs); e != nil {
			return nil, e
		}
		entry.zip64 = needs[0] || needs[1]
		entry.size, e = archiveInt(values[0])
		if e != nil {
			return nil, e
		}
		entry.compressed, e = archiveInt(values[1])
		if e != nil {
			return nil, e
		}
		entry.local, e = archiveInt(values[2])
		if e != nil || values[3] != 0 {
			return nil, errOutputArchive
		}
		fileHeader := zip.FileHeader{Name: string(nameBytes), CreatorVersion: creator, ExternalAttrs: binary.LittleEndian.Uint32(header[38:])}
		mode := fileHeader.Mode()
		if !mode.IsRegular() && !mode.IsDir() {
			return nil, errOutputArchive
		}
		entry.directory = mode.IsDir()
		if entry.directory && (entry.size != 0 || entry.compressed != 0 || entry.crc != 0) {
			return nil, errOutputArchive
		}
		entry.name, e = outputArchiveName(string(nameBytes), entry.directory)
		if e != nil {
			return nil, e
		}
		if e = x.register(entry.name, entry.directory); e != nil {
			return nil, e
		}
		if entry.size > x.limits.MaxExpandedBytes-declared {
			return nil, errOutputArchive
		}
		declared += entry.size
		if _, e = x.selected(entry.name, entry.directory, entry.size); e != nil {
			return nil, e
		}
		local, e := archiveReadAt(raw, entry.local, 30, offset)
		if e != nil {
			return nil, e
		}
		if binary.LittleEndian.Uint32(local) != 0x04034b50 || binary.LittleEndian.Uint16(local[4:]) > 45 || binary.LittleEndian.Uint16(local[6:]) != entry.flags || binary.LittleEndian.Uint16(local[8:]) != entry.method {
			return nil, errOutputArchive
		}
		ln, le := int(binary.LittleEndian.Uint16(local[26:])), int(binary.LittleEndian.Uint16(local[28:]))
		if ln != nameLength || !archiveRegion(entry.local+30, int64(ln+le), offset) {
			return nil, errOutputArchive
		}
		localName, e := archiveReadAt(raw, entry.local+30, ln, offset)
		if e != nil || !bytes.Equal(localName, nameBytes) {
			return nil, errOutputArchive
		}
		localExtra, e := archiveReadAt(raw, entry.local+30+int64(ln), le, offset)
		if e != nil {
			return nil, e
		}
		lc, ls := uint64(binary.LittleEndian.Uint32(local[18:])), uint64(binary.LittleEndian.Uint32(local[22:]))
		localValues := []uint64{ls, lc}
		localNeeds := []bool{ls == math.MaxUint32, lc == math.MaxUint32}
		if e = archiveZIP64Extra(localExtra, localValues, localNeeds); e != nil {
			return nil, e
		}
		localCRC := binary.LittleEndian.Uint32(local[14:])
		if entry.flags&8 == 0 {
			if localCRC != entry.crc || localValues[0] != uint64(entry.size) || localValues[1] != uint64(entry.compressed) {
				return nil, errOutputArchive
			}
		} else if localCRC != 0 && localCRC != entry.crc || localValues[0] != 0 && localValues[0] != uint64(entry.size) || localValues[1] != 0 && localValues[1] != uint64(entry.compressed) {
			return nil, errOutputArchive
		}
		entry.data = entry.local + 30 + int64(ln+le)
		if !archiveRegion(entry.data, entry.compressed, offset) {
			return nil, errOutputArchive
		}
		entry.end = entry.data + entry.compressed
		entries = append(entries, entry)
		cursor += 46 + int64(nameLength+extraLength+commentLength)
	}
	if int64(len(entries)) != count || cursor != end {
		return nil, errOutputArchive
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].local < entries[j].local })
	if len(entries) == 0 || entries[0].local != 0 {
		return nil, errOutputArchive
	}
	for i, entry := range entries {
		boundary := offset
		if i+1 < len(entries) {
			boundary = entries[i+1].local
		}
		gap := boundary - entry.end
		if entry.flags&8 == 0 {
			if gap != 0 {
				return nil, errOutputArchive
			}
			continue
		}
		// Bound the complete 32/64-bit descriptor footprint; standard archive/zip
		// owns its CRC interpretation and deliberately ignores size hints.
		if gap != 12 && gap != 16 && gap != 20 && gap != 24 {
			return nil, errOutputArchive
		}
		first, e := archiveReadAt(raw, entry.end, 4, boundary)
		if e != nil {
			return nil, e
		}
		signature := binary.LittleEndian.Uint32(first) == 0x08074b50
		if signature && gap != 16 && gap != 24 || !signature && gap != 12 && gap != 20 {
			return nil, errOutputArchive
		}
	}
	return entries, nil
}

func archiveZIP64Extra(extra []byte, values []uint64, needs []bool) error {
	found := false
	for len(extra) > 0 {
		if len(extra) < 4 {
			return errOutputArchive
		}
		id, n := binary.LittleEndian.Uint16(extra), int(binary.LittleEndian.Uint16(extra[2:]))
		extra = extra[4:]
		if n > len(extra) {
			return errOutputArchive
		}
		data := extra[:n]
		extra = extra[n:]
		if id == 0x0017 || id == 0x9901 {
			return errOutputArchive
		}
		if id != 1 {
			continue
		}
		if found {
			return errOutputArchive
		}
		found = true
		for i, need := range needs {
			if !need {
				continue
			}
			width := 8
			if i == 3 {
				width = 4
			}
			if len(data) < width {
				return errOutputArchive
			}
			if width == 8 {
				values[i] = binary.LittleEndian.Uint64(data)
			} else {
				values[i] = uint64(binary.LittleEndian.Uint32(data))
			}
			data = data[width:]
		}
	}
	for _, need := range needs {
		if need && !found {
			return errOutputArchive
		}
	}
	return nil
}
func (x *outputArchiveExtractor) extractZIP(raw *os.File, size int64) error {
	entries, err := x.zipDirectory(raw, size)
	if err != nil {
		return err
	}
	// The actual directory count was bounded before the standard reader can
	// allocate its file inventory. It remains the authoritative decoder/CRC reader.
	reader, err := zip.NewReader(raw, size)
	if err != nil {
		return err
	}
	if len(reader.File) != len(entries) {
		return errOutputArchive
	}
	byData := make(map[int64]outputZIPEntry, len(entries))
	for _, entry := range entries {
		byData[entry.data] = entry
	}
	for _, file := range reader.File {
		if err = x.ctx.Err(); err != nil {
			return err
		}
		data, e := file.DataOffset()
		if e != nil {
			return e
		}
		entry, ok := byData[data]
		name, e := outputArchiveName(file.Name, file.Mode().IsDir())
		if !ok || e != nil || name != entry.name || file.Mode().IsDir() != entry.directory || file.Method != entry.method || file.Flags != entry.flags || file.CRC32 != entry.crc || file.CompressedSize64 != uint64(entry.compressed) || file.UncompressedSize64 != uint64(entry.size) {
			return errOutputArchive
		}
		x.result.Entries++
		stream, e := file.Open()
		if e != nil {
			return e
		}
		counted := outputArchiveCountReader{x.ctx, stream, &x.result.ExpandedBytes, x.limits.MaxExpandedBytes}
		relative, e := x.selected(entry.name, entry.directory, entry.size)
		if e == nil {
			e = x.consume(relative, entry.directory, entry.size, counted)
		}
		e = errors.Join(e, stream.Close())
		if e != nil {
			return e
		}
	}
	return nil
}
