//go:build all || unit
// +build all unit

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package gocql

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/apache/cassandra-gocql-driver/v2/lz4"
	"github.com/apache/cassandra-gocql-driver/v2/snappy"
)

type benchCodec struct {
	compressor Compressor
	// segments is set for compressors usable for native protocol v5 segment
	// compression, which the spec restricts to lz4.
	segments bool
}

var benchCodecs = []benchCodec{
	{compressor: lz4.LZ4Compressor{}, segments: true},
	{compressor: snappy.SnappyCompressor{}},
}

type benchPayload struct {
	name string
	data []byte
}

const benchSelectStatement = "SELECT id, name, email, created_at FROM ks.users WHERE id = ?"

// benchSelectParams are the parameters of a typical single-partition read.
// The issue this guards against (#1617) was a fan-out of ~20k such queries.
func benchSelectParams() *queryParams {
	return &queryParams{
		consistency:      LocalQuorum,
		values:           []queryValues{{value: bytes.Repeat([]byte{0xab}, 16)}},
		pageSize:         5000,
		defaultTimestamp: true,
	}
}

// benchQueryBody returns the uncompressed body of a v4 QUERY frame, which is
// what framer.finish compresses for every request.
func benchQueryBody(b *testing.B) []byte {
	f := newFramer(nil, protoVersion4, nil)
	if err := f.writeQueryFrame(1, benchSelectStatement, benchSelectParams(), nil); err != nil {
		b.Fatal(err)
	}
	return append([]byte(nil), f.buf[frameHeadSize:]...)
}

// benchRowsBody returns the body of a real ROWS result frame (~10 KiB).
func benchRowsBody(b *testing.B) []byte {
	data, err := readGzipData("testdata/frames/bench_parse_result.gz")
	if err != nil {
		b.Fatal(err)
	}
	return data
}

// benchSyntheticRows returns size bytes laid out like a ROWS result body: a
// random uuid, an increasing timestamp and a short text column per row. It is
// deterministic so runs before and after a change compress the same input.
func benchSyntheticRows(size int) []byte {
	words := strings.Fields("active pending archived user admin guest eu-west us-east ap-south " +
		"read write delete standard premium trial cassandra gocql driver")
	rnd := rand.New(rand.NewSource(1617))
	ts := int64(1_700_000_000_000)

	buf := make([]byte, 0, size+256)
	for len(buf) < size {
		uuid := make([]byte, 16)
		rnd.Read(uuid)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(uuid)))
		buf = append(buf, uuid...)

		ts += rnd.Int63n(1000)
		buf = binary.BigEndian.AppendUint32(buf, 8)
		buf = binary.BigEndian.AppendUint64(buf, uint64(ts))

		var text []byte
		for n := 1 + rnd.Intn(6); n > 0; n-- {
			text = append(text, words[rnd.Intn(len(words))]...)
			text = append(text, ' ')
		}
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(text)))
		buf = append(buf, text...)
	}
	return buf[:size]
}

// benchAppend benchmarks op twice: with a nil destination, as the framer
// passes today, and with a reused destination that already has capacity for
// the result, which isolates allocations made by the compressor itself.
func benchAppend(b *testing.B, name string, srcLen int, op func(dst []byte) ([]byte, error)) {
	b.Run(name+"/dst=nil", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(srcLen))
		for i := 0; i < b.N; i++ {
			if _, err := op(nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run(name+"/dst=reused", func(b *testing.B) {
		buf, err := op(nil)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.SetBytes(int64(srcLen))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := op(buf[:0]); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkCompressor measures each Compressor method on its own, so that the
// cost of the compressor's internal state is visible separately from the
// framer around it.
func BenchmarkCompressor(b *testing.B) {
	query := benchQueryBody(b)
	large := benchSyntheticRows(1 << 20)
	framePayloads := []benchPayload{
		{name: "query", data: query},
		{name: "rows-10KiB", data: benchRowsBody(b)},
		{name: "rows-1MiB", data: large},
	}
	segmentPayloads := []benchPayload{
		{name: "query", data: query},
		{name: "rows-segment", data: large[:maxSegmentPayloadSize]},
	}

	for _, codec := range benchCodecs {
		c := codec.compressor
		for _, p := range framePayloads {
			p := p
			compressed, err := c.AppendCompressedWithLength(nil, p.data)
			if err != nil {
				b.Fatal(err)
			}
			prefix := "codec=" + c.Name() + "/payload=" + p.name
			benchAppend(b, prefix+"/op=compress-v4", len(p.data), func(dst []byte) ([]byte, error) {
				return c.AppendCompressedWithLength(dst, p.data)
			})
			benchAppend(b, prefix+"/op=decompress-v4", len(p.data), func(dst []byte) ([]byte, error) {
				return c.AppendDecompressedWithLength(dst, compressed)
			})
		}

		if !codec.segments {
			continue
		}
		for _, p := range segmentPayloads {
			p := p
			compressed, err := c.AppendCompressed(nil, p.data)
			if err != nil {
				b.Fatal(err)
			}
			prefix := "codec=" + c.Name() + "/payload=" + p.name
			benchAppend(b, prefix+"/op=compress-v5", len(p.data), func(dst []byte) ([]byte, error) {
				return c.AppendCompressed(dst, p.data)
			})
			benchAppend(b, prefix+"/op=decompress-v5", len(p.data), func(dst []byte) ([]byte, error) {
				return c.AppendDecompressed(dst, compressed, uint32(len(p.data)))
			})
		}
	}
}

// BenchmarkFramerCompressedWrite measures what a connection pays to build one
// compressed request frame: a new framer per request (as conn.exec does), the
// QUERY body, and compression of the body (v4) or of its segments (v5).
func BenchmarkFramerCompressedWrite(b *testing.B) {
	blob := benchSyntheticRows(1 << 20)
	type request struct {
		name      string
		statement string
		params    func() *queryParams
	}
	requests := []request{
		{name: "select", statement: benchSelectStatement, params: benchSelectParams},
		{
			name:      "insert-1MiB",
			statement: "INSERT INTO ks.blobs (id, data) VALUES (?, ?)",
			params: func() *queryParams {
				return &queryParams{
					consistency: LocalQuorum,
					values:      []queryValues{{value: blob[:16]}, {value: blob}},
				}
			},
		},
	}

	for _, codec := range benchCodecs {
		c := codec.compressor
		versions := []byte{protoVersion4}
		if codec.segments {
			versions = append(versions, protoVersion5)
		}
		for _, version := range versions {
			for _, req := range requests {
				req, version := req, version
				params := req.params()
				build := func() (*framer, error) {
					f := newFramer(c, version, nil)
					if err := f.writeQueryFrame(1, req.statement, params, nil); err != nil {
						return nil, err
					}
					if version > protoVersion4 {
						if err := f.prepareModernLayout(); err != nil {
							return nil, err
						}
					}
					return f, nil
				}
				name := fmt.Sprintf("codec=%s/proto=v%d/request=%s", c.Name(), version, req.name)
				b.Run(name, func(b *testing.B) {
					f, err := build()
					if err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					b.SetBytes(int64(f.uncompressedBodySize))
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if _, err := build(); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}

// BenchmarkFramerCompressedRead measures what a connection pays to receive
// one compressed response: a new framer per frame reading and decompressing
// the body (v4, as conn.recv does), or reading and decompressing one segment
// (v5, as conn.recvSegment does).
func BenchmarkFramerCompressedRead(b *testing.B) {
	large := benchSyntheticRows(1 << 20)
	responses := []benchPayload{
		{name: "rows-10KiB", data: benchRowsBody(b)},
		{name: "rows-1MiB", data: large},
	}
	segments := []benchPayload{
		{name: "rows-10KiB", data: benchRowsBody(b)},
		{name: "rows-segment", data: large[:maxSegmentPayloadSize]},
	}

	for _, codec := range benchCodecs {
		c := codec.compressor
		for _, p := range responses {
			p := p
			compressed, err := c.AppendCompressedWithLength(nil, p.data)
			if err != nil {
				b.Fatal(err)
			}
			b.Run("codec="+c.Name()+"/proto=v4/response="+p.name, func(b *testing.B) {
				r := bytes.NewReader(nil)
				b.ReportAllocs()
				b.SetBytes(int64(len(p.data)))
				for i := 0; i < b.N; i++ {
					head := frameHeader{
						version: protoVersion4 | protoDirectionMask,
						flags:   flagCompress,
						op:      opResult,
						length:  len(compressed),
					}
					r.Reset(compressed)
					f := newFramer(c, protoVersion4, nil)
					if err := f.readFrame(r, &head); err != nil {
						b.Fatal(err)
					}
				}
			})
		}

		if !codec.segments {
			continue
		}
		for _, p := range segments {
			p := p
			segment, err := newCompressedSegment(p.data, true, c)
			if err != nil {
				b.Fatal(err)
			}
			b.Run("codec="+c.Name()+"/proto=v5/response="+p.name, func(b *testing.B) {
				r := bytes.NewReader(nil)
				b.ReportAllocs()
				b.SetBytes(int64(len(p.data)))
				for i := 0; i < b.N; i++ {
					r.Reset(segment)
					if _, _, err := readCompressedSegment(r, c); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
