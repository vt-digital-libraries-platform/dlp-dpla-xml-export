# VT Digital Library to DPLA XML Export

Virginia Tech repo of QDC metadata for DPLAVA.
Harvested at https://github.com/dplava/vt

This repository holds the code that exports metadata from the [VT Digital Library](https://digital.lib.vt.edu/)
as QDC XML for the [Digital Public Library of America (DPLA)](https://dp.la), plus the XML it produces.

## How the two repositories connect

| Repository                                                                                                                            | What it holds                                                                                                                                    |
| ------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| [vt-digital-libraries-platform/dlp-dpla-xml-export](https://github.com/vt-digital-libraries-platform/dlp-dpla-xml-export) (this repo) | Export code and the generated XML, one folder per collection                                                                                     |
| [dplava/vt](https://github.com/dplava/vt)                                                                                             | XML only: the approved collection folders, copied from this repo. DPLA harvests from here (branches `master` and `dpla-harvest`, kept identical) |

1. Metadata is edited in the VT Digital Library, not in either repo.
2. `dlp-dpla-xml-export.py` reads the public items and writes one XML file per item into a collection folder here.
3. Approved collection folders (the allow list in `.gitignore`) are committed here.
4. Those folders, without any code, are copied to `dplava/vt` on both branches.
5. DPLA(ingest@dp.la) harvests every 6 months from main branch of `dplava/vt` in mid Dec and mid June.

## Layout

- One folder per collection, named after the collection (for example `taubman-museum`, `vt-insect-collection`).
- One XML file per public item, named by the item's identifier (Barter items use their `other_identifier`).
- The collection name DPLA shows comes from `dcterms:isPartOf` inside each record, not from the folder name.
- Folder names come from the `identifier-folder-mapping-for-dpla-xml-export` DynamoDB table (prefix rules,
  longest match wins). Items with no matching rule go to `other/`, which is never committed.

## Last update

December 2026: 60 collections, 26,075 records sent to `dplava/vt`.
