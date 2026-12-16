package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	mp "github.com/Facetomyself/mihomo-pool"
	"os"
	"path/filepath"
	"time"
)

// Cache only accepted nodes, never raw input or the subscription address. A
// timeout may reuse the same source's snapshot; a rejection or empty pool may not.
type accepted struct {
	Source [32]byte
	At     time.Time
	Nodes  []mp.NodeSpec
	Report mp.ParseReport
}

var errSnapshot = errors.New("no matching, recent private snapshot")

func readAccepted(path, source string, ttl time.Duration) ([]mp.NodeSpec, mp.ParseReport, error) {
	var snap accepted
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > 32<<20 {
		return nil, mp.ParseReport{}, errSnapshot
	}
	b, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(b, &snap) != nil || snap.Source != sha256.Sum256([]byte(source)) || len(snap.Nodes) == 0 || snap.Report.Kept != len(snap.Nodes) || time.Since(snap.At) < 0 || time.Since(snap.At) > ttl {
		return nil, mp.ParseReport{}, errSnapshot
	}
	return snap.Nodes, snap.Report, nil
}
func saveAccepted(path, source string, nodes []mp.NodeSpec, report mp.ParseReport) error {
	if len(nodes) == 0 || len(nodes) != report.Kept {
		return errSnapshot
	}
	if _, err := os.Lstat(path); err == nil {
		if _, _, err = readAccepted(path, source, 1<<63-1); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	b, err := json.Marshal(accepted{Source: sha256.Sum256([]byte(source)), At: time.Now().UTC(), Nodes: nodes, Report: report})
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".snapshot-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if err2 := f.Close(); err == nil {
		err = err2
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
