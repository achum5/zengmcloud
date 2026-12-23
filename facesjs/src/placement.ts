import svgs from "./svgs.ts";
import type { FaceConfig, Feature, FeatureInfo } from "./common.ts";
import { warpFeature } from "./warp.ts";

// How a face is put together: which drawing each feature is (featureSvg), and where it goes (featureOps). Everything that draws a face - display in a page, or code that places the parts somewhere else, like on a 3D head - reads it from here, so they can't disagree.

// In the order they're drawn
export const featureInfos: readonly FeatureInfo[] = [
  {
    name: "hairBg",
    positions: [null],
    scaleFatness: true,
  },
  {
    name: "body",
    positions: [null],
  },
  {
    name: "jersey",
    positions: [null],
  },
  {
    name: "ear",
    positions: [
      [55, 325],
      [345, 325],
    ],
    scaleFatness: true,
  },
  {
    name: "head",
    positions: [null], // Meaning it just gets placed into the SVG with no translation
    scaleFatness: true,
  },
  {
    name: "eyeLine",
    positions: [null],
  },
  {
    name: "smileLine",
    positions: [
      [150, 435],
      [250, 435],
    ],
  },
  {
    name: "miscLine",
    positions: [null],
  },
  {
    name: "facialHair",
    positions: [null],
    scaleFatness: true,
  },
  {
    name: "eye",
    positions: [
      [140, 310],
      [260, 310],
    ],
  },
  {
    name: "eyebrow",
    positions: [
      [140, 270],
      [260, 270],
    ],
  },
  {
    name: "mouth",
    positions: [[200, 440]],
  },
  {
    name: "nose",
    positions: [[200, 370]],
  },
  {
    name: "hair",
    positions: [null],
    scaleFatness: true,
  },
  {
    name: "glasses",
    positions: [null],
    scaleFatness: true,
  },
  {
    name: "accessories",
    positions: [null],
    scaleFatness: true,
  },
];

const hats = new Set(["hat", "hat2", "hat3", "santa-hat"]);

// Hair that doesn't fit under a hat is drawn as one of these instead. Any other hair is not drawn at all.
export const underHat: Record<string, string> = {
  ...Object.fromEntries(
    [
      "afro",
      "afro2",
      "curly",
      "curly2",
      "curly3",
      "faux-hawk",
      "hair",
      "high",
      "juice",
      "messy-short",
      "messy",
      "middle-part",
      "parted",
      "shaggy1",
      "shaggy2",
      "short3",
      "spike",
      "spike2",
      "spike3",
      "spike4",
      "braids-long",
      "lineup",
      "locs-long",
      "locs-short",
      "long-curls",
      "man-bun",
      "mullet",
      "receding",
      "slick-back",
    ].map((id) => [id, "short"]),
  ),
  ...Object.fromEntries(
    [
      "blowoutFade",
      "curlyFade1",
      "curlyFade2",
      "dreads",
      "fauxhawk-fade",
      "tall-fade",
      "comb-over",
      "cornrows-back",
      "cornrows-curved",
      "curly-fringe",
      "frohawk",
      "locs-fade",
      "mini-afro",
      "quiff",
      "twists-fade",
      "waves",
    ].map((id) => [id, "short-fade"]),
  ),
};

// The SVG markup of one feature of a face, in its colors, or undefined if there's nothing to draw. The colors must be valid already.
export const featureSvg = (
  face: FaceConfig,
  name: Feature,
): string | undefined => {
  const feature = face[name] as { id: string; shave?: string; color?: string };
  if (!feature || !svgs[name]) {
    return;
  }

  let id = feature.id;
  if (hats.has(face.accessories?.id) && name === "hair") {
    id = Object.hasOwn(underHat, id) ? underHat[id]! : "none";
    face = { ...face, hair: { ...face.hair, hairline: 0, volume: 0 } };
  }

  const svg = (svgs[name] as Record<string, string>)[id];
  if (!svg) {
    return;
  }

  const shave = feature.shave;
  // Eyebrows and facial hair can have a color of their own
  const hairColor =
    (name === "eyebrow" || name === "facialHair") && feature.color
      ? feature.color
      : face.hair.color;

  const warped = warpFeature(svg, face, name);
  return (
    shave
      ? warped
          .replaceAll("$[faceShave]", shave)
          .replaceAll("$[headShave]", shave)
      : warped
  )
    .replaceAll("$[skinColor]", face.body.color)
    .replaceAll("$[hairColor]", hairColor)
    .replaceAll("$[primary]", face.teamColors[0])
    .replaceAll("$[secondary]", face.teamColors[1])
    .replaceAll("$[accent]", face.teamColors[2]);
};

export type BBox = { x: number; y: number; width: number; height: number };

// One step of putting a feature in its place: an SVG transform, the same one as a matrix [a, b, c, d, e, f], and what to divide the width of its lines by to keep them as thick as drawn. Each one goes after (inside) the previous one.
export type FeatureOp = {
  transform: string;
  matrix: [number, number, number, number, number, number];
  strokeFactor?: number;
};

const translate = (x: number, y: number): FeatureOp => ({
  transform: `translate(${x} ${y})`,
  matrix: [1, 0, 0, 1, x, y],
});

const rotate = (angle: number, cx: number, cy: number): FeatureOp => {
  const rad = (angle * Math.PI) / 180;
  const cos = Math.cos(rad);
  const sin = Math.sin(rad);
  return {
    transform: `rotate(${angle} ${cx} ${cy})`,
    matrix: [
      cos,
      sin,
      -sin,
      cos,
      cx - cos * cx + sin * cy,
      cy - sin * cx - cos * cy,
    ],
  };
};

// Scale relative to the center of the bounding box, like in Raphael.
// Set x and y to 1 and this does nothing. Higher = bigger, lower = smaller.
const scale = (x: number, y: number, cx: number, cy: number): FeatureOp => {
  const tx = (cx * (1 - x)) / x;
  const ty = (cy * (1 - y)) / y;

  const op: FeatureOp = {
    transform: `scale(${x} ${y}) translate(${tx} ${ty})`,
    matrix: [x, 0, 0, y, cx * (1 - x), cy * (1 - y)],
  };

  // Keep apparent stroke width constant, similar to how Raphael does it (I think)
  if (
    Math.abs(x) !== 1 ||
    Math.abs(y) !== 1 ||
    Math.abs(x) + Math.abs(y) !== 2
  ) {
    op.strokeFactor = (Math.abs(x) + Math.abs(y)) / 2;
  }

  return op;
};

// Defines the range of fat/skinny, relative to the original width of the default head.
const fatScale = (fatness: number) => 0.8 + 0.2 * fatness;

const number = (value: unknown, normal: number) =>
  typeof value === "number" && Number.isFinite(value) ? value : normal;

// Where a feature goes: for each place it's drawn (two, for eyes and other pairs), the steps to get there. bbox is the bounding box of its markup from featureSvg.
export const featureOps = (
  face: FaceConfig,
  info: FeatureInfo,
  bbox: BBox,
): FeatureOp[][] => {
  const feature = face[info.name] as Record<string, any>;
  const cx = bbox.x + bbox.width / 2;
  const cy = bbox.y + bbox.height / 2;

  const x = number(feature.x, 0);
  const y =
    number(feature.y, 0) +
    // Lines on the chin stay on it
    (info.name === "miscLine" && String(feature.id).startsWith("chin")
      ? number(face.head?.chin, 0)
      : 0);
  // A drawing stretched to nothing has no way back
  const width = Math.max(0.1, number(feature.width, 1));
  const height = Math.max(0.1, number(feature.height, 1));

  return info.positions.map((position, i) => {
    const ops: FeatureOp[] = [];
    const moveX = info.positions.length > 1 && i === 0 ? -x : x;

    if (position !== null) {
      // Special case, for the pinocchio nose it should not be centered but should stick out to the left or right
      let anchorX = cx;
      if (feature.id === "nose4" || feature.id === "pinocchio") {
        anchorX = feature.flip ? bbox.x + bbox.width : bbox.x;
      }
      ops.push(translate(position[0] + moveX - anchorX, position[1] + y - cy));
    } else if (moveX !== 0 || y !== 0) {
      ops.push(translate(moveX, y));
    }

    if (Object.hasOwn(feature, "angle")) {
      ops.push(rotate((i === 0 ? 1 : -1) * feature.angle, cx, cy));
    }

    // Flip if feature.flip is specified or if this is the second position (for eyes and eyebrows). Scale if feature.size is specified.
    const size = Object.hasOwn(feature, "size") ? feature.size : 1;
    if (info.name === "body" || info.name === "jersey") {
      const bodySize = face.body.size !== undefined ? face.body.size : 1;
      ops.push(scale(bodySize, 1, cx, cy));
    } else {
      const flip = feature.flip || i === 1;
      if (width !== 1 || height !== 1) {
        ops.push(scale((flip ? -1 : 1) * size * width, size * height, cx, cy));
      } else if (flip) {
        ops.push(scale(-size, size, cx, cy));
      } else if (size !== 1) {
        ops.push(scale(size, size, cx, cy));
      }
    }

    if (info.scaleFatness) {
      if (position !== null) {
        // Scale individual feature relative to the edge of the head. If fatness is 1, then there are 47 pixels on each side. If fatness is 0, then there are 78 pixels on each side.
        const distance = (78 - 47) * (1 - face.fatness);
        ops.push(translate(distance - bbox.x, 0 - bbox.y));
      } else {
        ops.push(scale(fatScale(face.fatness), 1, cx, cy));
      }
    }

    return ops;
  });
};
