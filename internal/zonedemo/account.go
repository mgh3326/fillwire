package zonedemo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
)

const accountFile = "account.json"

func bindAccount(ctx context.Context, dir string, client Exchange, hasOrders bool) error {
	uid, err := client.UID(ctx)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || uid <= 0 {
		// The response or exchange error may contain account data.
		return errors.New("could not read the Spot Demo account UID")
	}
	digest := sha256.Sum256([]byte(strconv.FormatInt(uid, 10)))
	want := hex.EncodeToString(digest[:])
	path := filepath.Join(dir, accountFile)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		if hasOrders {
			return errors.New("account.json is missing for a journal with orders")
		}
		return writeAccount(path, want)
	}
	if err != nil || !info.Mode().IsRegular() {
		return errors.New("account.json cannot be read")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read account.json: %w", err)
	}
	var stored map[string]string
	if err := json.Unmarshal(data, &stored); err != nil || len(stored) != 1 || stored["account_sha256"] == "" {
		return errors.New("account.json has an invalid binding")
	}
	if stored["account_sha256"] != want {
		return errors.New("account.json does not match the Spot Demo account")
	}
	return nil
}

func writeAccount(path, digest string) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".account-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, err = fmt.Fprintf(file, "{\"account_sha256\":\"%s\"}\n", digest)
	if err == nil {
		err = file.Sync()
	}
	if err := errors.Join(err, file.Close()); err != nil {
		return fmt.Errorf("write account.json: %w", err)
	}
	// The journal opener syncs the directory before returning.
	return os.Rename(file.Name(), path)
}
