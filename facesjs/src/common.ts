export type Overrides = {
  [key: string]: boolean | string | number | any[] | Overrides;
};

export const genders = ["male", "female"] as const;
export type Gender = (typeof genders)[number];

export const features = [
  "accessories",
  "body",
  "ear",
  "eye",
  "eyebrow",
  "eyeLine",
  "facialHair",
  "glasses",
  "hair",
  "hairBg",
  "head",
  "jersey",
  "miscLine",
  "mouth",
  "nose",
  "smileLine",
] as const;
export type Feature = (typeof features)[number];

export const races = ["white", "black", "brown", "asian"] as const;
export type Race = (typeof races)[number];

export type TeamColors = [string, string, string];

export const defaultTeamColors: TeamColors = ["#89bfd3", "#7a1319", "#07364f"];

export type FeatureInfo = {
  id?: string;
  name: Feature;
  positions: [null] | [number, number][];
  scaleFatness?: boolean;
  shiftWithEyes?: boolean;
  opaqueLines?: boolean;
};

// Dials any feature can have on top of its own, all optional: a face without them is drawn as it always was. Read by featureOps (placement.ts).
export type Dials = {
  // Moved: down the face, and across it - a pair (eyes, eyebrows...), each that much further from the middle
  x?: number;
  y?: number;
  // Stretched, on top of size
  width?: number;
  height?: number;
};

export type FaceConfig = {
  fatness: number;
  teamColors: TeamColors;
  hairBg: {
    id: string;
  };
  body: {
    id: string;
    color: string;
    size: number;
  };
  jersey: {
    id: string;
  };
  ear: Dials & {
    id: string;
    size: number;
  };
  head: {
    id: string;
    shave: string;
    // Wider or narrower from the cheeks down (1 as drawn), and the chin this much lower or higher (0 as drawn)
    jaw?: number;
    chin?: number;
  };
  eyeLine: {
    id: string;
  };
  smileLine: {
    id: string;
    size: number;
  };
  miscLine: {
    id: string;
  };
  facialHair: {
    id: string;
    // hair.color if unset
    color?: string;
    // Hangs this much lower off the chin (0 as drawn)
    length?: number;
  };
  eye: Dials & {
    id: string;
    angle: number;
    size?: number;
  };
  eyebrow: Dials & {
    id: string;
    angle: number;
    size?: number;
    // hair.color if unset
    color?: string;
  };
  hair: {
    id: string;
    color: string;
    flip: boolean;
    // The front edge this much lower on the forehead, or higher if negative (0 as drawn)
    hairline?: number;
    // Stands this much further off the head, or less if negative (0 as drawn)
    volume?: number;
  };
  mouth: Dials & {
    id: string;
    flip: boolean;
    size?: number;
  };
  nose: Dials & {
    id: string;
    flip: boolean;
    size: number;
  };
  glasses: {
    id: string;
  };
  accessories: {
    id: string;
  };
};
