package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/therealshek/llmgate/internal/eval/schema"
)

func TestRunGenerateRejectsIdenticalOutAndProjectionPaths(t *testing.T) {
	dir := t.TempDir()
	same := filepath.Join(dir, "schedule.json")
	sameUnnormalized := filepath.Join(dir, ".", "schedule.json")

	err := runGenerate([]string{
		"-profile", "sweep",
		"-seed", "1",
		"-rates", "1",
		"-step-duration", "1s",
		"-out", same,
		"-projection-out", sameUnnormalized,
	})
	if err == nil {
		t.Fatal("expected error when -out and -projection-out resolve to the same path")
	}
	if _, statErr := os.Stat(same); !os.IsNotExist(statErr) {
		t.Fatalf("expected no output file to be written, stat err = %v", statErr)
	}

	linkDir := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, linkDir); err != nil {
		t.Fatalf("symlink parent dir: %v", err)
	}
	viaSymlink := filepath.Join(linkDir, "schedule.json")
	if err := runGenerate([]string{
		"-profile", "sweep",
		"-seed", "1",
		"-rates", "1",
		"-step-duration", "1s",
		"-out", same,
		"-projection-out", viaSymlink,
	}); err == nil {
		t.Fatal("expected error when -out and -projection-out alias through a symlinked parent dir")
	}
	if _, statErr := os.Stat(same); !os.IsNotExist(statErr) {
		t.Fatalf("expected no output file to be written for symlink alias, stat err = %v", statErr)
	}

	nestedReal := filepath.Join(dir, "new", "schedule.json")
	nestedLink := filepath.Join(linkDir, "new", "schedule.json")
	if err := runGenerate([]string{
		"-profile", "sweep",
		"-seed", "1",
		"-rates", "1",
		"-step-duration", "1s",
		"-out", nestedReal,
		"-projection-out", nestedLink,
	}); err == nil {
		t.Fatal("expected error when -out and -projection-out alias through a symlinked ancestor with missing subdir")
	}
	if _, statErr := os.Stat(nestedReal); !os.IsNotExist(statErr) {
		t.Fatalf("expected no nested output file to be written for symlink alias, stat err = %v", statErr)
	}
}

func TestRunGenerateProjectionMatchesProjectWarmupDigest(t *testing.T) {
	dir := t.TempDir()
	schedPath := filepath.Join(dir, "schedule.json")
	genProjPath := filepath.Join(dir, "gen-proj.json")
	cmdProjPath := filepath.Join(dir, "cmd-proj.json")

	if err := runGenerate([]string{
		"-profile", "sweep",
		"-seed", "42",
		"-rates", "1",
		"-step-duration", "1s",
		"-warmup-count", "1",
		"-out", schedPath,
		"-projection-out", genProjPath,
	}); err != nil {
		t.Fatalf("runGenerate failed: %v", err)
	}

	if err := runProject([]string{
		"-schedule", schedPath,
		"-out", cmdProjPath,
	}); err != nil {
		t.Fatalf("runProject failed: %v", err)
	}

	genProj, err := schema.LoadProjection(genProjPath)
	if err != nil {
		t.Fatalf("LoadProjection(gen): %v", err)
	}
	cmdProj, err := schema.LoadProjection(cmdProjPath)
	if err != nil {
		t.Fatalf("LoadProjection(project): %v", err)
	}
	if genProj.WarmupSHA256 != cmdProj.WarmupSHA256 {
		t.Fatalf("warmup_sha256 mismatch: generate=%s project=%s", genProj.WarmupSHA256, cmdProj.WarmupSHA256)
	}
	if genProj.ScheduleSHA256 != cmdProj.ScheduleSHA256 {
		t.Fatalf("schedule_sha256 mismatch: generate=%s project=%s", genProj.ScheduleSHA256, cmdProj.ScheduleSHA256)
	}
}
