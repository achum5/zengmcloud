import type { BODY_LODS } from "./bodyLods.data.ts";
import type { StreetBottom, StreetTop } from "./figure.ts";
import { STREET_BOTTOMS, STREET_TOPS } from "./streetWear.ts";

// HIS COARSER BODIES IN THE STREET CLOTHES MOST ARE IN (see realCloth.ts:
// everybody in a room of the team's - the bus, the gym), made once as the
// others are (see bodyLods.data.ts): 2 ms of each frame, they were a dozen
// seconds and more of a scene with every man in it his finest body, 16,000
// faces. Each pair fetched only when a man is in it. The rest, worn by few
// and seldom, are made there.
type Made = (typeof BODY_LODS)[number];
export const STREET_LODS: Partial<
	Record<`${StreetTop}-${StreetBottom}`, () => Promise<{ LODS: Made }>>
> = {
	"tee-jeans": () => import("./streetLods/tee-jeans.data.ts"),
	"tee-shorts": () => import("./streetLods/tee-shorts.data.ts"),
	"crew-joggers": () => import("./streetLods/crew-joggers.data.ts"),
	"crew-jeans": () => import("./streetLods/crew-jeans.data.ts"),
	"crew-shorts": () => import("./streetLods/crew-shorts.data.ts"),
	"hoodie-joggers": () => import("./streetLods/hoodie-joggers.data.ts"),
};
// (The pair he is in: which of a top with a bottom, as they are counted.)
export const streetPair = (k: number) =>
	`${STREET_TOPS[Math.floor(k / STREET_BOTTOMS.length)]!}-${STREET_BOTTOMS[k % STREET_BOTTOMS.length]!}` as const;
