import type { FarCard } from "./farCard.ts";

const far = new WeakMap<object, FarCard>();
export const isFar = (gl: object, card: FarCard) => {
	far.set(gl, card);
};
// The far card this is, if it is one (told of what the court's thread can't
// ask it - see gpu/scene.ts, the card timed; gpu/manyDraws.ts).
export const farOf = (gl: object): FarCard | undefined => far.get(gl);
