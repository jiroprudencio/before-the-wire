# Before the Wire Dashboard Wireframe

One payment needs a call. The other 99 have cleared. Give the operator enough context to identify the supplier, understand the hold, and verify the new beneficiary while keeping the batch totals in view.

![Payment Control Room proposal showing S$186,400 on hold, 99 released payments, and an unverified beneficiary change for Meridian Marine Supplies](dashboard-wireframe.png)

The example uses the recorded 100-payment Meridian simulation. The ledger held invoice `INV-2048` for S$186,400. The Flink Streaming Agent matched the supplier’s note to that invoice through a 130 ms MCP lookup. The full finding appeared after 37.22 seconds. [Meridian run record](../demo/meridian-run.json)

## What the Award Winners Do

- **Finix Payment Management Dashboard, 2024 UX Design Award, Product.** The jury highlighted how Finix guides operators from prioritising a dispute to gathering its evidence and making a decision. Apply that sequence to a single selected payment. Show the hold first, put the original note beside the agent’s invoice match, and place the callback action under the evidence. [Award and jury assessment](https://ux-design-awards.com/winners/2024-1-finix-payment-management-dashboard)
- **Crewview, 2026 MUSE Design Awards, Silver.** Its vessel overview surfaces exceptions among thousands of containers. A split view lets the crew investigate while retaining the surrounding context. Keep the batch count and released total visible while the operator inspects Meridian. [Award and project description](https://design.museaward.com/winners-info.php?id=41497)

## Figma Colour Variables

Midnight navy anchors the dashboard. Warm ivory keeps the ledger easy to scan on a shared screen. Reserve brass and its champagne tint for the held invoice and the unverified beneficiary. In Figma, store the hex values as primitives and alias them to the roles below. [Figma’s guide to tokens, variables, and styles](https://help.figma.com/hc/en-us/articles/18490793776023-Update-1-Tokens-variables-and-styles)

| Colour | Hex | Example Figma Variable | Use |
| --- | --- | --- | --- |
| Midnight navy | `#101C30` | `text/primary`, `action/primary` | Main text, brand bar, and callback button |
| Warm ivory | `#F7F5EF` | `surface/canvas`, `text/inverse` | Canvas and text on navy |
| Slate | `#526071` | `text/secondary` | Column labels, supporting details, and receipt metadata on ivory |
| Antique brass | `#78592D` | `status/hold/text` | Pause icon, “On hold”, and “Unverified” labels on champagne |
| Champagne | `#F2EBDD` | `status/hold/surface` | Held row and unverified-version background |
| Mist | `#D9DCE0` | `border/subtle` | Decorative separators between groups |

With these exact values, navy on ivory measures **15.65:1**, slate on ivory **5.89:1**, and brass on champagne **5.42:1**. Each pair exceeds WCAG AA’s 4.5:1 minimum for normal text. Pair the words **On hold** and **Released** with pause and check icons so operators can distinguish both states in greyscale. [WCAG contrast minimum](https://www.w3.org/WAI/WCAG22/Understanding/contrast-minimum.html) · [WCAG use of colour](https://www.w3.org/WAI/WCAG22/Understanding/use-of-color.html)

## Typography and Layout

| Element | Typeface and Weight | Suggested Size |
| --- | --- | --- |
| Held amount | IBM Plex Sans Semibold, tabular figures | 48–56 px |
| Page and section headings | IBM Plex Sans Semibold | 32 px and 20 px |
| Body and controls | IBM Plex Sans Regular and Medium | 16 px |
| Table amounts, invoice IDs, versions, and receipts | IBM Plex Mono Regular or Medium | 14–16 px |

Use right-aligned amounts in the ledger. Both typefaces belong to IBM’s open-source Plex family. [IBM Plex](https://github.com/IBM/plex)

On desktop, use a 12-column grid, an 8 px spacing scale, and a 24 px gutter. Give seven columns to the ledger and five to the selected exception. On a narrow screen, stack the exposure summary, held payment and note, evidence, and callback in reading order. Keep routine payments and the technical receipt behind labelled disclosures.

## Interactions to Review

1. **Read the batch.** Keep **Simulated batch** beside the title. **Live Confluent** describes the connection that processed those simulated payments.
2. **Investigate the change.** Show **Approved v1** beside **Current v2 · unverified**. Keep the MCP receipt expandable under the agent finding. The callback action follows the instruction to contact the supplier through the number already on file.
3. **Confirm the outcome.** After the simulated callback confirms the current version, the Meridian ledger should show 100 released, zero held, and S$0 on hold. A callback for the old version leaves the hold in place.
4. **Inspect the stream.** The compact lineage row follows `btw_exceptions` → `btw-investigate-v1` → `btw_findings`. Its link opens the native Confluent Stream Lineage view for the configured cluster. The run-specific MCP receipt remains available in the exception panel.

## Render Details

This review image was produced with the built-in ImageGen tool. The Figma values and font names above are the implementation specification. The rendered PNG approximates them.

<details>
<summary>Final ImageGen prompt</summary>

Create the final, navy-centric editorial wireframe for Before the Wire. Use the supplied earlier wireframe as an edit target. Retain its one-screen layout, business facts, exact interface copy, obvious selected payment, and main proof of the live run. Restyle it throughout as a restrained, high-end institutional finance product with flat solid colours and crisp typographic hierarchy. Landscape monitor artboard, straight-on, edge to edge.
Use this precise minimalist Figma palette: midnight navy #101C30 is the brand, primary text, button, and hero background. Warm ivory #F7F5EF is the single light paper for the work area, for text on navy, and for the released check mark on navy. Slate #526071 is for secondary text on ivory. Antique brass #78592D text on very pale champagne #F2EBDD only for the held payment and current unverified bank details. Neutral #D9DCE0 fine divider lines. Zero green, teal, orange, saturated blue, gradients, textures, glows, drop shadows, decorative gold, and purely decorative badges. Flat brushed-brass hue, never metallic sheen. Lean into professional luxury through space, alignment, and immaculate type. Use IBM Plex Sans 400/500/600 for headings/body and large tabular headline numerals. IBM Plex Mono 400/500 for ledger amounts, INV-2048, version numbers, MCP receipt, and Kafka topics. Give the title and brand a restrained, confident weight.
Place “Before the Wire” and “Live Confluent” in the slim top bar, with an ivory outlined status dot. The entire top summary band (including the title area if useful) should be solid midnight navy; the dramatically largest value “S$186,400” and the label “Simulated exposure on hold” are ivory on navy. 1 On hold, 99 Released, and 100 Payments are smaller side-by-side on the same navy. Keep simple pause and check symbols plus explicit text labels. Use a quiet ivory outline for Start batch when on navy. The lower two-column workspace is warm ivory with paper-thin neutral dividers and 6px radii at most. One left payment ledger and one right exception review. Left: Meridian Marine Supplies, INV-2048, S$186,400, On hold, 99 released payments, and the supplier note. Right: Approved v1 → Current · unverified v2, agent finding linking Tuas dry-dock delivery to INV-2048, independent call using the number on file, and “Confirm simulated callback”. This is the single solid navy button in the light work area. Preserve “MCP receipt · queryData · 130 ms”. At the bottom preserve “Stream Lineage” and the exact monospace identifiers “btw_exceptions → btw-investigate-v1 → btw_findings”, plus “Open in Confluent ↗”. Do not change a number or invent data. Do not print a palette, annotations, design notes or a legend external to the UI. Maintain breathing room, readable text, and uncluttered geometry throughout.

</details>
