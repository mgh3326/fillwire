# go-kis, folded into fillwire

This tree is github.com/mgh3326/go-kis at commit 836e62c (the commit fillwire
pinned), copied in by hk 7577 (operator decision 2026-11-30
fold-into-fillwire). go-kis is archived; changes land here.

Changes from 836e62c are in fillwire's git history. The copy itself only
rewrote the import path (`github.com/mgh3326/go-kis/...` →
`github.com/mgh3326/fillwire/internal/gokis/...`) and made two tests that
located files with `runtime.Caller` use paths relative to the package
directory, because fillwire builds with `-trimpath`. `examples/` and the
go-kis CI and module files were not copied.

README.md and MUTATION_TESTS.md are go-kis's own documents as of 836e62c.
