// WHAT OF HOW HIS FACE MOVES HIS HEAD IS MADE WITH (see headGeo.ts): apart
// from the rest of it (see faceRig.ts), which moves him on the graphics
// card, made already. In with it, a change to his smile was a change to what
// makes heads, and every head kept on the device was made again for it (see
// headStore.ts).

// (Points along each of his eyes' lids' edges.)
export const LID_SAMPLES = 8;
// (A millimeter of him, in faces.js units.)
export const MM = 400 / 232;
// (His jaw's hinge: so far up from the line between his lips, and back from
// his face there.)
export const HINGE = { up: 28 * MM, back: 82 * MM };
