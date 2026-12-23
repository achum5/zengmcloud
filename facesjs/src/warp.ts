import svgpath from "svgpath";
import type { FaceConfig, Feature } from "./common.ts";

// Bends a drawing, for the dials that are more than a move or a stretch: a wider jaw, a longer chin, a higher hairline. Every point of the drawing's paths goes through the same map, so whatever is drawn there (each head, each beard) bends along with it.

type Warp = (x: number, y: number) => [number, number];

// 0 at a, 1 at b, smooth between and level past them
const ramp = (a: number, b: number, value: number) => {
  const t = Math.max(0, Math.min(1, (value - a) / (b - a)));
  return t * t * (3 - 2 * t);
};

// A dial from a face, which can be any JSON: a number, no further than its limits
const dial = (value: unknown, normal: number, min: number, max: number) =>
  typeof value === "number" && Number.isFinite(value)
    ? Math.max(min, Math.min(max, value))
    : normal;

// How far each dial goes
export const dialRanges = {
  "head.jaw": [0.8, 1.4],
  "head.chin": [-12, 30],
  "facialHair.length": [-20, 60],
  "hair.hairline": [-30, 25],
  "hair.volume": [-30, 50],
} as const satisfies Record<string, readonly [number, number]>;

// The skull all heads are drawn on, from the ears up: the middle, and how far it is from there to the side and to the top
const skull = { x: 200, y: 300, width: 150, height: 200 };

// Its outline, the curve C100 0 150 60 150 200 in those units: for a direction (0 = sideways, 1 = straight up), how far it is to it, compared to a circle's 1
const skullOutline = Array.from({ length: 65 }, (_, i) => {
  const t = i / 64;
  const x = (1 - t) ** 3 + 3 * (1 - t) ** 2 * t + 3 * (1 - t) * t * t * (2 / 3);
  const y = 3 * (1 - t) ** 2 * t * 0.7 + 3 * (1 - t) * t * t + t ** 3;
  return { angle: Math.atan2(y, x), out: Math.hypot(x, y) };
});
const skullOut = (angle: number) => {
  const i = skullOutline.findIndex((point) => point.angle >= angle);
  if (i <= 0) {
    return 1;
  }
  const a = skullOutline[i - 1]!;
  const b = skullOutline[i]!;
  return (
    a.out + ((b.out - a.out) * (angle - a.angle)) / (b.angle - a.angle || 1)
  );
};

const faceWarp = (face: FaceConfig): Warp | undefined => {
  const jaw = dial(face.head?.jaw, 1, ...dialRanges["head.jaw"]);
  const chin = dial(face.head?.chin, 0, ...dialRanges["head.chin"]);
  if (jaw === 1 && chin === 0) {
    return;
  }
  return (x, y) => {
    const dx = x - skull.x;
    let further = (jaw - 1) * Math.abs(dx) * ramp(320, 430, y);
    if (further > 0) {
      // Wider at the jaw than at the cheeks looks like the mumps
      const room = Math.max(0, skull.width - Math.abs(dx));
      further *= room / (room + further);
    }
    return [x + Math.sign(dx) * further, y + chin * ramp(400, 500, y)];
  };
};

const facialHairWarp = (face: FaceConfig): Warp | undefined => {
  const length = dial(
    face.facialHair?.length,
    0,
    ...dialRanges["facialHair.length"],
  );
  if (length === 0) {
    return;
  }
  return (x, y) => [
    x,
    // Most in the middle, so it hangs rather than the jaw getting lower
    y +
      length * ramp(465, 510, y) * Math.max(0, 1 - ((x - skull.x) / 130) ** 2),
  ];
};

// The shade of hair cut to nothing (a fade, a shaved head) lies on the skin, so it has no volume
const hairWarp = (face: FaceConfig, shade: boolean): Warp | undefined => {
  const hairline = dial(face.hair?.hairline, 0, ...dialRanges["hair.hairline"]);
  const volume = shade
    ? 0
    : dial(face.hair?.volume, 0, ...dialRanges["hair.volume"]);
  if (hairline === 0 && volume === 0) {
    return;
  }
  return (x, y) => {
    const dx = x - skull.x;
    const dy = y - skull.y;

    // The hairline moves, and the outline of the hair and the sideburns stay
    const up = Math.min(1, Math.max(0, -dy / skull.height));
    const halfWidth = skull.width * Math.sqrt(1 - up * up);
    const across = halfWidth > 0 ? Math.abs(dx) / halfWidth : 1;
    const down =
      hairline *
      (1 - ramp(0.78, 0.97, across)) *
      ramp(105, 170, y) *
      (1 - ramp(215, 300, y));

    // The outline moves straight out from the middle of the head, most at the top, and never into the skull
    const u = Math.abs(dx) / skull.width;
    const v = -dy / skull.height;
    let scale = 1;
    if (volume !== 0 && v > 0) {
      const onSkull = skullOut(Math.atan2(v, u));
      const out = Math.hypot(u, v) / onSkull;
      const upward = v / (out * onSkull);
      const further =
        ((volume / skull.height) *
          ramp(0.8, 1, out) *
          (0.35 + 0.65 * upward) *
          ramp(0, 0.35, upward)) /
        onSkull;
      scale = Math.max(Math.min(out, 1.01), out + further) / out;
    }

    return [skull.x + dx * scale, skull.y + dy * scale + down];
  };
};

const warpsFor = (
  face: FaceConfig,
  feature: Feature,
  path: string,
): (Warp | undefined)[] => {
  if (feature === "head") {
    // The shade of a shaved head has the same hairline as the hair on it
    return path.includes("$[headShave]")
      ? [hairWarp(face, true)]
      : [faceWarp(face)];
  }
  if (feature === "facialHair") {
    return [facialHairWarp(face), faceWarp(face)];
  }
  if (feature === "hair") {
    return [hairWarp(face, path.includes("url("))];
  }
  return [];
};

const round = (value: number) => Math.round(value * 100) / 100;

// Pieces no longer than this, so a long curve drawn with a few points bends like one drawn with many
const maxPiece = 45;

const warpPath = (d: string, warps: Warp[]) => {
  const at = (x: number, y: number): [number, number] => {
    let point: [number, number] = [x, y];
    for (const warp of warps) {
      point = warp(...point);
    }
    return point;
  };
  const text = (x: number, y: number) => {
    const point = at(x, y);
    return `${round(point[0])} ${round(point[1])}`;
  };

  let out = "";
  let startX = 0;
  let startY = 0;

  const curve = (
    x0: number,
    y0: number,
    x1: number,
    y1: number,
    x2: number,
    y2: number,
    x3: number,
    y3: number,
  ) => {
    const length =
      Math.hypot(x1 - x0, y1 - y0) +
      Math.hypot(x2 - x1, y2 - y1) +
      Math.hypot(x3 - x2, y3 - y2);
    if (length > maxPiece) {
      // Split in half (de Casteljau)
      const mid = (a: number, b: number) => (a + b) / 2;
      const [ax, ay] = [mid(x0, x1), mid(y0, y1)];
      const [bx, by] = [mid(x1, x2), mid(y1, y2)];
      const [cx, cy] = [mid(x2, x3), mid(y2, y3)];
      const [dx, dy] = [mid(ax, bx), mid(ay, by)];
      const [ex, ey] = [mid(bx, cx), mid(by, cy)];
      const [fx, fy] = [mid(dx, ex), mid(dy, ey)];
      curve(x0, y0, ax, ay, dx, dy, fx, fy);
      curve(fx, fy, ex, ey, cx, cy, x3, y3);
      return;
    }
    out += `C${text(x1, y1)} ${text(x2, y2)} ${text(x3, y3)}`;
  };
  const line = (x0: number, y0: number, x1: number, y1: number) => {
    const pieces = Math.ceil(Math.hypot(x1 - x0, y1 - y0) / maxPiece) || 1;
    for (let i = 1; i <= pieces; i++) {
      out += `L${text(x0 + ((x1 - x0) * i) / pieces, y0 + ((y1 - y0) * i) / pieces)}`;
    }
  };

  svgpath(d)
    .abs()
    .unshort()
    .unarc()
    .iterate((segment, _index, x, y) => {
      switch (segment[0]) {
        case "M":
          [, startX, startY] = segment;
          out += `M${text(startX, startY)}`;
          break;
        case "L":
          line(x, y, segment[1], segment[2]);
          break;
        case "H":
          line(x, y, segment[1], y);
          break;
        case "V":
          line(x, y, x, segment[1]);
          break;
        case "C":
          curve(
            x,
            y,
            segment[1],
            segment[2],
            segment[3],
            segment[4],
            segment[5],
            segment[6],
          );
          break;
        case "Q":
          curve(
            x,
            y,
            x + ((segment[1] - x) * 2) / 3,
            y + ((segment[2] - y) * 2) / 3,
            segment[3] + ((segment[1] - segment[3]) * 2) / 3,
            segment[4] + ((segment[2] - segment[4]) * 2) / 3,
            segment[3],
            segment[4],
          );
          break;
        case "Z":
        case "z":
          line(x, y, startX, startY);
          out += "Z";
          break;
      }
    });

  return out;
};

// svg is a drawing with its color placeholders still in it
export const warpFeature = (
  svg: string,
  face: FaceConfig,
  feature: Feature,
): string => {
  if (feature !== "head" && feature !== "facialHair" && feature !== "hair") {
    return svg;
  }
  return svg.replaceAll(/<path\b[^>]*>/g, (path) => {
    const warps = warpsFor(face, feature, path).filter(
      (warp) => warp !== undefined,
    );
    return warps.length === 0
      ? path
      : path.replace(
          /(\sd=")([^"]*)"/,
          (_all, before: string, d: string) =>
            `${before}${warpPath(d, warps)}"`,
        );
  });
};
