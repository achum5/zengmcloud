import { expect, test } from "vitest";
import { faceToSvgString } from "./faceToSvgString.ts";
import { generate } from "./generate.ts";
import { withoutRetired } from "./retired.ts";
import { svgsIndex } from "./svgs-index.ts";

const wearing = (hair: string, hairBg = "none") => {
  const face = generate({ accessories: { id: "none" } });
  face.hair.id = hair;
  face.hairBg.id = hairBg;
  return face;
};

test("a face saved with a retired haircut is drawn with one there is", () => {
  for (const [hair, hairBg] of [
    ["braids-long", "braids-long"],
    ["cornrows-back", "cornrow-braids"],
    ["locs-long", "locs-long"],
    ["locs-short", "locs-short"],
    ["long-curls", "long-curls"],
    ["mullet", "mullet"],
    ...[
      "comb-over",
      "cornrows-curved",
      "curly-fringe",
      "frohawk",
      "lineup",
      "locs-fade",
      "man-bun",
      "mini-afro",
      "quiff",
      "receding",
      "slick-back",
      "twists-fade",
      "waves",
    ].map((id) => [id, "none"]),
  ] as [string, string][]) {
    const old = wearing(hair, hairBg);
    const face = withoutRetired(old);
    expect(svgsIndex.hair).toContain(face.hair.id);
    expect(svgsIndex.hairBg).toContain(face.hairBg.id);
    expect(face.hair.id).not.toBe("bald");
    expect(faceToSvgString(old)).toBe(faceToSvgString(face));
    // The caller's own is left alone
    expect(old.hair.id).toBe(hair);
  }
});

test("any other face is handed back as it is", () => {
  const face = wearing("afro");
  expect(withoutRetired(face)).toBe(face);
});
