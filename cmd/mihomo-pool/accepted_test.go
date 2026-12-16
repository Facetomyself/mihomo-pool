package main

import (
	mp "github.com/Facetomyself/mihomo-pool"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAcceptedSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "last.json")
	src := "source A"
	list := []mp.NodeSpec{{Name: "test"}}
	rep := mp.ParseReport{Kept: 1}
	for i := 0; i < 2; i++ {
		if err := saveAccepted(path, src, list, rep); err != nil {
			t.Fatal(err)
		}
	}
	if ns, _, err := readAccepted(path, src, time.Hour); err != nil || ns[0].Name != "test" {
		t.Fatal("fresh snapshot lost")
	}
	if _, _, err := readAccepted(path, "B", time.Hour); err == nil {
		t.Fatal("accepted wrong source")
	}
	if _, _, err := readAccepted(path, src, -1); err == nil {
		t.Fatal("accepted expired snapshot")
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readAccepted(path, src, time.Hour); err == nil {
		t.Fatal("accepted public snapshot")
	}
}
