// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"

	toml "github.com/pelletier/go-toml"
)

// storeProduct mirrors the fields simplestore reads from products/*.toml. The
// dashboard manages products through these; the store picks up changes via its
// live-reload watcher. Price is in USD (the store converts to DCR at order
// time using the exchange rate).
type storeProduct struct {
	Title       string   `toml:"title" json:"title"`
	SKU         string   `toml:"sku" json:"sku"`
	Description string   `toml:"description" json:"description"`
	Tags        []string `toml:"tags,omitempty" json:"tags"`
	Price       float64  `toml:"price" json:"price"`
	Shipping    bool     `toml:"shipping,omitempty" json:"shipping"`
	Disabled    bool     `toml:"disabled,omitempty" json:"disabled"`
	// SendFilename is a path (relative to the store dir) to a file the store
	// delivers to the buyer once the order's invoice settles - i.e. a digital
	// download. The toml key is "sendfilename" to match simplestore's Product
	// field (go-toml matches it case-insensitively).
	SendFilename string `toml:"sendfilename,omitempty" json:"sendfilename,omitempty"`
}

type storeProductsFile struct {
	Products []storeProduct `toml:"products"`
}

var storeSKURE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// storeTagRE bounds a category tag to a short label of letters/digits/spaces and
// a few separators. Tags are interpolated into generated storefront templates
// (section headings and `{{ if eq . "<tag>" }}` guards), so they must not carry
// template or embed metacharacters such as { } [ ] " or =.
var storeTagRE = regexp.MustCompile(`^[\p{L}\p{N} &.,'/+-]{1,48}$`)

// storeFieldInjectionTokens are markup sequences that must never appear in a
// product field, since the theme generator places title/tags into generated
// template source. They would otherwise allow store template/embed injection
// (and, via an absolute-path embed, arbitrary server-file read).
var storeFieldInjectionTokens = []string{"--embed", "--form", "{{", "}}"}

const storeProductsFilename = "products.toml"

// validateProductContent rejects product titles/tags that could inject into the
// generated storefront templates. Description is rendered as a template data
// value (escaped at render), so it is not constrained here.
func validateProductContent(p storeProduct) error {
	for _, tok := range storeFieldInjectionTokens {
		if strings.Contains(p.Title, tok) {
			return fmt.Errorf("title may not contain %q", tok)
		}
	}
	for _, t := range p.Tags {
		if !storeTagRE.MatchString(t) {
			return fmt.Errorf("tag %q must be 1-48 chars of letters, digits, spaces or & . , ' / + -", t)
		}
	}
	return nil
}

func (s *storeController) productsDir() string {
	return filepath.Join(s.storeDir, "products")
}

// listProducts reads every products/*.toml and returns the products in stable
// order, last SKU winning on collision.
func (s *storeController) listProducts() ([]storeProduct, error) {
	s.productsMu.Lock()
	defer s.productsMu.Unlock()
	return s.listProductsLocked()
}

func (s *storeController) listProductsLocked() ([]storeProduct, error) {
	dir := s.productsDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return []storeProduct{}, nil
		}
		return nil, err
	}
	bySKU := map[string]storeProduct{}
	var order []string
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".toml" {
			continue
		}
		full := filepath.Join(dir, e.Name())
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", e.Name(), err)
		}
		var pf storeProductsFile
		if err := toml.Unmarshal(data, &pf); err != nil {
			return nil, fmt.Errorf("parse %s: %w", e.Name(), err)
		}
		for _, p := range pf.Products {
			if _, seen := bySKU[p.SKU]; !seen {
				order = append(order, p.SKU)
			}
			bySKU[p.SKU] = p
		}
	}
	out := make([]storeProduct, 0, len(order))
	for _, sku := range order {
		out = append(out, bySKU[sku])
	}
	return out, nil
}

// writeAllProductsLocked consolidates the full product set into products.toml
// (via a unique temp file + atomic rename so the store's watcher never reads a
// partial file) and removes any other *.toml in products/. Caller must hold
// s.productsMu and must have successfully merged all *.toml files via
// listProductsLocked.
func (s *storeController) writeAllProductsLocked(products []storeProduct) error {
	dir := s.productsDir()
	data, err := toml.Marshal(storeProductsFile{Products: products})
	if err != nil {
		return err
	}
	if err := atomicWriteFile(filepath.Join(dir, storeProductsFilename), data, 0o600); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() || e.Name() == storeProductsFilename || filepath.Ext(e.Name()) != ".toml" {
			continue
		}
		_ = os.Remove(filepath.Join(dir, e.Name()))
	}
	return nil
}

// saveProduct upserts a product by SKU. When create is true the SKU must not
// already exist (so adding a product never silently overwrites an existing one);
// when false it updates the matching product, or adds it if absent.
func (s *storeController) saveProduct(p storeProduct, create bool) error {
	if !storeSKURE.MatchString(p.SKU) {
		return fmt.Errorf("sku must be 1-64 chars of letters, digits, dash or underscore")
	}
	if p.Title == "" {
		return fmt.Errorf("title is required")
	}
	if math.IsNaN(p.Price) || math.IsInf(p.Price, 0) || p.Price < 0 {
		return fmt.Errorf("price must be a finite non-negative number")
	}
	if err := validateProductContent(p); err != nil {
		return err
	}
	// Reject a digital-download path that escapes the store dir at write time, so
	// the operator hears about it now rather than at delivery. sendOrderFiles
	// re-checks, because an order snapshots the product it was placed against.
	if p.SendFilename != "" {
		rel, err := s.validateStoreMediaRel(p.SendFilename)
		if err != nil {
			return fmt.Errorf("sendfilename: %w", err)
		}
		p.SendFilename = rel
	}
	s.productsMu.Lock()
	defer s.productsMu.Unlock()
	products, err := s.listProductsLocked()
	if err != nil {
		return err
	}
	replaced := false
	for i := range products {
		if products[i].SKU == p.SKU {
			if create {
				return fmt.Errorf("a product with SKU %q already exists", p.SKU)
			}
			products[i] = p
			replaced = true
			break
		}
	}
	if !replaced {
		products = append(products, p)
	}
	return s.writeAllProductsLocked(products)
}

// saveStoreFile writes an uploaded file to relPath under the store dir via
// os.Root (creating parent dirs), returning the cleaned relative path. The
// path is gated by validateStoreMediaRel (no templates, no operational dirs,
// no traversal). When overwrite is false an existing file is left untouched
// and an error returned, so an upload never silently clobbers a
// cover/download/banner. Symlinks at parent dirs or target are refused or
// bypassed safely via os.Root, and partial writes are removed on failure.
func (s *storeController) saveStoreFile(relPath string, overwrite bool, src io.Reader) (string, error) {
	rel, err := s.validateStoreMediaRel(relPath)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(s.storeDir, 0o700); err != nil {
		return "", err
	}
	root, err := os.OpenRoot(s.storeDir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if fi, err := root.Lstat(rel); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("refusing to write through a symlink")
		}
		if !overwrite {
			return "", fmt.Errorf("file already exists: %s", rel)
		}
		if !fi.Mode().IsRegular() {
			return "", fmt.Errorf("target is not a regular file")
		}
	}
	if overwrite {
		if err := rootAtomicWrite(root, rel, src, 0o644); err != nil {
			return "", err
		}
		return rel, nil
	}
	if dir := path.Dir(rel); dir != "." {
		if err := root.MkdirAll(dir, 0o700); err != nil {
			return "", err
		}
	}
	// O_EXCL on create closes the create-time TOCTOU/symlink window; remove
	// the partial file on copy/close failure so retries do not hit ErrExist.
	f, err := root.OpenFile(rel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(f, src); err != nil {
		_ = f.Close()
		_ = root.Remove(rel)
		return "", err
	}
	if err := f.Close(); err != nil {
		_ = root.Remove(rel)
		return "", err
	}
	return rel, nil
}

// deleteProduct removes a product by SKU.
func (s *storeController) deleteProduct(sku string) error {
	s.productsMu.Lock()
	defer s.productsMu.Unlock()
	products, err := s.listProductsLocked()
	if err != nil {
		return err
	}
	out := make([]storeProduct, 0, len(products))
	for _, p := range products {
		if p.SKU != sku {
			out = append(out, p)
		}
	}
	return s.writeAllProductsLocked(out)
}
