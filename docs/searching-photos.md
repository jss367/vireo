# Searching photos

The shared search box on photo pages searches metadata already scanned into
your library: filenames, folder paths and names, keywords, species names,
camera and lens details, dates, numeric camera settings, ratings, color labels,
locations, and current predictions. It also searches the values of stored file
tags, including captions, titles, authors, copyright, and custom tags.

Search matches whole words by default. For example, `tern` finds *Common
Tern* but skips *Western Cattle Egret*. Hyphens and underscores separate
words. Use **Keywords** to limit the search to keyword names.

| Search | What it matches |
| --- | --- |
| `tern` | The word *tern*, including in *Common Tern* |
| `tern*` | Words starting with *tern*, including *terns* |
| `*tern*` | The letters *tern* anywhere, including in *Western* |
| `"common tern"` | That exact phrase within a single value, such as a caption or species name |

A plain search term can still match any part of a filename. For example,
`7688` finds `_D857688.NEF`. Numeric settings match from the start of a
number, so `5.6` finds f/5.6 and `7688` skips shutter count 157688.
Vireo skips internal values such as file hashes, byte counts, and computed
scores.

Separate words can match different fields. Use uppercase operators to combine
searches.

| Search | Finds photos with |
| --- | --- |
| `hawk Canon` | Both words anywhere in their metadata |
| `hawk AND Canon` | The same matches as `hawk Canon` |
| `hawk OR owl` | Either word |
| `hawk NOT perched` | `hawk` and no `perched` match |
| `(hawk OR owl) AND Monterey` | Either bird word, plus `Monterey` |
| `"morning light"` | That exact phrase within one metadata value |
| `NOT (hawk OR owl)` | Neither word |

`NOT` applies first, then `AND`, then `OR`. Parentheses override that order.
Lowercase `and`, `or`, and `not` are ordinary search words. Put uppercase
operator words, literal asterisks, or filenames containing parentheses in
double quotes to search for them literally. Within a phrase, `\"` means a
literal double quote and `\\` means a literal backslash. Percent signs and
underscores are literal.

Results update as you type. An unfinished expression, such as `hawk OR`,
shows a message and keeps the last valid filters applied until you finish or
clear the search. Searches are limited to 4,096 characters and 16 levels of
parentheses or negation.

Search combines with the page's scope and other filters. In Browse, choose
**Save view → Save new live view** to reuse the whole expression. In the
rule builder, **All metadata** offers literal **contains** and **doesn't
contain** rules. Use the main search box for Boolean syntax. Older saved
searches keep their original substring matching. Press Enter in the search
box to apply the new rules to the same text.

Metadata edits take effect immediately. For keywords, ratings, and color
labels, search uses the editable library values so removed tags and old
ratings in cached file metadata do not keep matching. Prediction searches
use the current label set and visible detections, including review status.
