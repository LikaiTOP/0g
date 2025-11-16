package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/0glabs/0g-storage-client/common/blockchain"
	"github.com/0glabs/0g-storage-client/core"
	"github.com/0glabs/0g-storage-client/indexer"
	"github.com/0glabs/0g-storage-client/node"
	"github.com/0glabs/0g-storage-client/transfer"
)

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func main() {
	indexerURL := flag.String("indexer", "", "indexer url (one of indexer or node is required)")
	nodes := flag.String("node", "", "comma-separated node urls")
	url := flag.String("url", "", "fullnode url (required by upload)")
	key := flag.String("key", "", "private key (required by upload)")
	src := flag.String("file", "4gb.bin", "source 4GB file path")
	parts := flag.Int("parts", 10, "number of parts to split into")
	partSize := flag.Int64("part-size", 400*1024*1024, "size of each part in bytes (default 400MB)")
	outDir := flag.String("outdir", "parts", "directory to write parts and downloads")
	timeout := flag.Duration("timeout", 0, "operation timeout, 0 means no timeout")
	// upload-related options (make explicit so behavior matches CLI defaults)
	skipTx := flag.Bool("skip-tx", true, "skip sending the on-chain transaction if it already exists")
	finalityRequired := flag.Bool("finality-required", false, "wait for file finality on nodes before completing upload")
	expectedReplica := flag.Uint("expected-replica", 1, "expected number of replications to upload")
	taskSize := flag.Uint("task-size", 10, "number of segments to upload in single rpc request")
	method := flag.String("method", "min", "method for selecting nodes: max|min|random or a number")
	flag.Parse()

	// require indexer for this example to simplify node selection
	if *indexerURL == "" {
		log.Fatal("--indexer is required for this example")
	}
	if *url == "" || *key == "" {
		log.Fatal("--url and --key are required")
	}

	must(os.MkdirAll(*outDir, 0o755))

	const GB = 1024 * 1024 * 1024
	size := int64(4) * GB
	st, err := os.Stat(*src)
	if os.IsNotExist(err) {
		log.Printf("source file %s not found, creating sparse file of %d bytes (~4GB)", *src, size)
		f, err := os.Create(*src)
		must(err)
		must(f.Truncate(size))
		f.Close()
		st, err = os.Stat(*src)
	}
	must(err)
	if st.Size() < size {
		log.Fatalf("source file %s size %d is less than expected 4GB (%d)", *src, st.Size(), size)
	}

	// open source
	srcF, err := os.Open(*src)
	must(err)
	defer srcF.Close()

	// prepare web3 client
	w3client := blockchain.MustNewWeb3(*url, *key)
	defer w3client.Close()

	// prepare node/indexer clients
	var uploader *transfer.Uploader
	var closer func()
	idx, err := indexer.NewClient(*indexerURL, indexer.IndexerClientOption{})
	must(err)
	// call indexer to get uploader (use signature without fullTrusted to match indexer API)
	up, err := idx.NewUploaderFromIndexerNodes(contextBackgroundOrTimeout(*timeout), 0, w3client, 1, nil, *method)
	must(err)
	uploader = up
	closer = idx.Close
	defer closer()

	// split and upload using SplitableUpload
	partRoots := make([]string, 0, *parts)
	partHashes := make([]string, 0, *parts)
	buf := make([]byte, *partSize)
	for i := 0; i < *parts; i++ {
		n, err := io.ReadFull(srcF, buf)
		if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
			log.Fatalf("failed to read part %d: %v", i, err)
		}
		if n == 0 {
			break
		}
		data := make([]byte, n)
		copy(data, buf[:n])
		iter, err := core.NewDataInMemory(data)
		must(err)

		// call SplitableUpload
		// capture original hash for verification
		h := sha256.New()
		if _, err := h.Write(data); err != nil {
			log.Fatalf("failed to hash part %d: %v", i, err)
		}
		partHashes = append(partHashes, hex.EncodeToString(h.Sum(nil)))

		// build explicit upload option (match CLI defaults unless overridden by flags)
		fin := transfer.TransactionPacked
		if *finalityRequired {
			fin = transfer.FileFinalized
		}
		opt := transfer.UploadOption{
			Tags:             nil,
			FinalityRequired: fin,
			TaskSize:         uint(*taskSize),
			ExpectedReplica:  uint(*expectedReplica),
			SkipTx:           *skipTx,
			Method:           *method,
		}

		txHashes, roots, err := uploader.SplitableUpload(contextBackgroundOrTimeout(*timeout), iter, *partSize, opt)
		if err != nil {
			log.Fatalf("SplitableUpload failed for part %d: %v", i, err)
		}
		if len(roots) == 0 {
			log.Fatalf("no root returned for part %d", i)
		}
		partRoots = append(partRoots, roots[0].Hex())
		log.Printf("uploaded part %d root=%s tx=%v", i, roots[0].Hex(), txHashes)
		if err == io.EOF {
			break
		}
	}

	// prepare downloader
	var dl transfer.IDownloader
	var dlCloser func()
	if *indexerURL != "" {
		idx, err := indexer.NewClient(*indexerURL, indexer.IndexerClientOption{})
		must(err)
		dl = idx
		dlCloser = idx.Close
	} else {
		clients := node.MustNewZgsClients(strings.Split(*nodes, ","))
		d, err := transfer.NewDownloader(clients)
		if err != nil {
			for _, c := range clients {
				c.Close()
			}
			log.Fatalf("Failed to create downloader: %v", err)
		}
		dl = d
		dlCloser = func() {
			for _, c := range clients {
				c.Close()
			}
		}
	}
	defer dlCloser()

	// download and verify
	for i, root := range partRoots {
		outPath := filepath.Join(*outDir, fmt.Sprintf("downloaded_part_%02d.bin", i))
		log.Printf("downloading root %s -> %s", root, outPath)
		must(dl.Download(contextBackgroundOrTimeout(*timeout), root, outPath, false))
		// compute sha and compare with original
		got, err := fileSHA256(outPath)
		must(err)
		ok := got == partHashes[i]
		log.Printf("part %d verify sha equal=%v", i, ok)
	}

	log.Printf("done: uploaded and downloaded %d parts", len(partRoots))
}

// minimal context helper to allow timeout or background
func contextBackgroundOrTimeout(d time.Duration) context.Context {
	if d <= 0 {
		return context.Background()
	}
	ctx, _ := context.WithTimeout(context.Background(), d)
	return ctx
}
