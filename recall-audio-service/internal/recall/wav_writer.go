package recall

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
)

const wavHeaderSize = 44

// wavWriter assembles successive WAV-encoded chunks emitted by the browser's
// extendable-media-recorder-wav-encoder into a single, well-formed WAV file.
//
// Each timeslice chunk is a complete WAV blob (44-byte header + raw PCM).
// wavWriter strips the per-chunk header, appends only the PCM payload, and on
// finalize() seeks back to offset 0 to write the correct RIFF/data sizes.
type wavWriter struct {
	file      *os.File
	dataBytes int64

	// Audio format fields captured from the first chunked WAV header.
	numChannels   uint16
	sampleRate    uint32
	bitsPerSample uint16
}

// newWavWriter creates (or truncates) the file at path, writes a 44-byte
// placeholder header and returns a writer ready to accept chunks.
func newWavWriter(path string) (*wavWriter, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create audio dir: %w", err)
	}

	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create wav file: %w", err)
	}

	// Reserve space for the header; it will be patched by finalize().
	if _, err := f.Write(make([]byte, wavHeaderSize)); err != nil {
		f.Close()
		return nil, fmt.Errorf("write wav placeholder header: %w", err)
	}

	return &wavWriter{file: f}, nil
}

// writeChunk accepts one dataavailable WAV blob from the browser.
// If the blob starts with a RIFF marker the 44-byte header is parsed
// (audio parameters are captured on the first such call) and only the
// PCM payload that follows is appended to the file.
func (w *wavWriter) writeChunk(data []byte) error {
	if len(data) == 0 {
		return nil
	}

	if len(data) >= wavHeaderSize && string(data[0:4]) == "RIFF" {
		if w.numChannels == 0 {
			w.numChannels = binary.LittleEndian.Uint16(data[22:24])
			w.sampleRate = binary.LittleEndian.Uint32(data[24:28])
			w.bitsPerSample = binary.LittleEndian.Uint16(data[34:36])
		}
		data = data[wavHeaderSize:]
	}

	if len(data) == 0 {
		return nil
	}

	n, err := w.file.Write(data)
	w.dataBytes += int64(n)
	return err
}

// finalize patches the WAV header at byte 0 with correct RIFF/data sizes,
// then closes the file.  It is safe to call even if no audio data was written.
func (w *wavWriter) finalize() error {
	defer w.file.Close()

	// Fall back to sensible defaults if no WAV header was ever received.
	if w.numChannels == 0 {
		w.numChannels = 1
		w.sampleRate = 16000
		w.bitsPerSample = 16
	}

	if _, err := w.file.Seek(0, 0); err != nil {
		return fmt.Errorf("seek to wav header: %w", err)
	}

	_, err := w.file.Write(buildWavHeader(w.numChannels, w.sampleRate, w.bitsPerSample, w.dataBytes))
	return err
}

// buildWavHeader constructs a standard 44-byte little-endian PCM WAV header.
func buildWavHeader(numChannels uint16, sampleRate uint32, bitsPerSample uint16, dataBytes int64) []byte {
	byteRate := sampleRate * uint32(numChannels) * uint32(bitsPerSample) / 8
	blockAlign := numChannels * bitsPerSample / 8

	h := make([]byte, wavHeaderSize)
	copy(h[0:4], "RIFF")
	binary.LittleEndian.PutUint32(h[4:8], uint32(36+dataBytes)) // file size - 8
	copy(h[8:12], "WAVE")
	copy(h[12:16], "fmt ")
	binary.LittleEndian.PutUint32(h[16:20], 16) // PCM fmt subchunk size
	binary.LittleEndian.PutUint16(h[20:22], 1)  // PCM audio format
	binary.LittleEndian.PutUint16(h[22:24], numChannels)
	binary.LittleEndian.PutUint32(h[24:28], sampleRate)
	binary.LittleEndian.PutUint32(h[28:32], byteRate)
	binary.LittleEndian.PutUint16(h[32:34], blockAlign)
	binary.LittleEndian.PutUint16(h[34:36], bitsPerSample)
	copy(h[36:40], "data")
	binary.LittleEndian.PutUint32(h[40:44], uint32(dataBytes))
	return h
}
