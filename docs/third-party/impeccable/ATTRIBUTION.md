# Bundled third-party material in the Impeccable skill

The vendored Impeccable skill (Apache-2.0, see the owning provenance record) contains two bodies of third-party MIT
work. Their license texts live beside the records, outside the skill tree, so no package byte or package hash changes.

Packages covered:

- `.agents/skills/impeccable`

Owning records: `docs/impeccable-provenance.json`.

## modern-screenshot

- Bundled file: `scripts/modern-screenshot.umd.js` in each package above, sha256
  `bb36665889124a0b6e15f16045265737449c3bdcf2712cdb08af3cfa01563e2b` (identical in every package).
- Work: modern-screenshot, <https://github.com/qq15725/modern-screenshot>, MIT, Copyright (c) 2021-present wxm.
- Attribution evidence: Impeccable's import commit
  [`81f880d0304d2c1fe7f0c470daa117459ae67394`](https://github.com/pbakaus/impeccable/commit/81f880d0304d2c1fe7f0c470daa117459ae67394)
  describes the file as the vendored modern-screenshot UMD and adds it at this path with this name. Together with the
  exact bundled sha256 above, that identifies the work; the license pin below does not.
- Purpose: preserves the MIT copyright and permission notice that the bundled library requires. In the package,
  `scripts/live-browser.js` loads the file as the in-page screenshot library.
- License copy: [LICENSE-modern-screenshot-MIT](LICENSE-modern-screenshot-MIT), verbatim from
  <https://github.com/qq15725/modern-screenshot/blob/2024d5888d5219025571339d41bdc07f58f851cc/LICENSE>
  (source SHA `2024d5888d5219025571339d41bdc07f58f851cc`), file sha256
  `1daae2db27daba18a7e21bb56e12e19b8de6c1197658921f09bbe550f7106579`.
- Unknown: the published release version and the original source commit of the bundled file are not established. The
  source SHA pins the license text only; it is not a claim about which revision was bundled. This record assigns the
  bundle no version.

## platform-design-skills

- Material: the package's `reference/ios.md` and `reference/android.md`, which the upstream NOTICE.md states are
  distilled from <https://github.com/ehmo/platform-design-skills> under MIT.
- Purpose: preserves the MIT permission notice for that derived material.
- License copy: [LICENSE-platform-design-skills-MIT](LICENSE-platform-design-skills-MIT), verbatim from
  <https://github.com/ehmo/platform-design-skills/blob/dc2be825d8b439caea78e9eaa8fb3ac23b0ff3e9/LICENSE>
  (source SHA `dc2be825d8b439caea78e9eaa8fb3ac23b0ff3e9`), file sha256
  `1126322e2cc8d165adc4c792eeb195717de2bcc7b39be1ce77959d78e87ef685`. Its copyright line names no holder.
- Unknown: the revision of platform-design-skills that Impeccable distilled from is not established. The source SHA
  pins the license text only.

## Manifest digest format

Each record's `upstream_manifest_sha256` is computed as: list the
package's relative paths in case-sensitive byte order (`LC_ALL=C sort`, no case folding), render each as
`<file sha256>  <relative path>` (two spaces) followed by LF, concatenate in that order, and take the SHA-256 of the
result. This is not an ordering of the rendered lines, which would sort by digest, and it differs from
`computedHash`, which orders by case-insensitive path (`sort -f`) and hashes path bytes plus file bytes. Recorded
digests are unchanged.
