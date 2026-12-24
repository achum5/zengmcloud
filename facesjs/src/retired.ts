import type { FaceConfig } from "./common.ts";

// Drawings this library had for a while and no longer does, and the one of its own each is drawn as now. Faces that were saved with one still say its old name.
const retired: { [name in "hair" | "hairBg"]: Record<string, string> } = {
  hair: {
    "braids-long": "cornrows",
    "comb-over": "parted",
    "cornrows-back": "cornrows",
    "cornrows-curved": "cornrows",
    "curly-fringe": "curlyFade2",
    frohawk: "fauxhawk-fade",
    lineup: "short",
    "locs-fade": "curlyFade1",
    "locs-long": "cornrows",
    "locs-short": "curly3",
    "long-curls": "afro2",
    "man-bun": "short2",
    "mini-afro": "short3",
    mullet: "shaggy1",
    quiff: "hair",
    receding: "short2",
    "slick-back": "short2",
    "twists-fade": "curlyFade1",
    waves: "crop",
  },
  hairBg: {
    "braids-long": "none",
    "cornrow-braids": "none",
    "locs-long": "none",
    "locs-short": "none",
    "long-curls": "none",
    mullet: "shaggy",
  },
};

const currentId = (name: string, id: string): string => {
  const ids = Object.hasOwn(retired, name)
    ? retired[name as keyof typeof retired]
    : undefined;
  return ids && Object.hasOwn(ids, id) ? ids[id]! : id;
};

// The face with only drawings that still exist: the same object, if it has no other
export const withoutRetired = <T extends FaceConfig | Record<string, any>>(
  face: T,
): T => {
  let out = face as Record<string, any>;
  for (const name of ["hair", "hairBg"]) {
    const feature = out[name];
    if (typeof feature?.id === "string") {
      const id = currentId(name, feature.id);
      if (id !== feature.id) {
        out = { ...out, [name]: { ...feature, id } };
      }
    }
  }
  return out as T;
};
