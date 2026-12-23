import type { BODY_LODS } from "./bodyLods.data.ts";
import type { StreetBottom, StreetTop } from "./figure.ts";
import { STREET_BOTTOMS, STREET_TOPS } from "./streetWear.ts";

// HIS COARSER BODIES IN HIS STREET CLOTHES, in every pair of them somebody is
// put in (figure.ts casualClothes: a man out hurt, on his team's bench in
// what he came in; realCloth.ts: everybody in a room of the team's - the bus,
// the gym), made once as the others are (see bodyLods.data.ts). Made there
// instead, 2 ms of each frame, they were seconds a pair - each man in one his
// finest body till then, 16,000 faces of him, a quarter of a phone's whole
// frame - and the rest of the bench waiting behind him, a phone's first
// quarter of a minute of a game two and three times its faces (2026-12-23).
// Each pair fetched only when a man is in it.
type Made = (typeof BODY_LODS)[number];
export const STREET_LODS: Partial<
	Record<`${StreetTop}-${StreetBottom}`, () => Promise<{ LODS: Made }>>
> = {
	"tee-jeans": () => import("./streetLods/tee-jeans.data.ts"),
	"tee-joggers": () => import("./streetLods/tee-joggers.data.ts"),
	"tee-shorts": () => import("./streetLods/tee-shorts.data.ts"),
	"crew-jeans": () => import("./streetLods/crew-jeans.data.ts"),
	"crew-joggers": () => import("./streetLods/crew-joggers.data.ts"),
	"crew-shorts": () => import("./streetLods/crew-shorts.data.ts"),
	"hoodie-jeans": () => import("./streetLods/hoodie-jeans.data.ts"),
	"hoodie-joggers": () => import("./streetLods/hoodie-joggers.data.ts"),
	"hoodie-shorts": () => import("./streetLods/hoodie-shorts.data.ts"),
	"track-jeans": () => import("./streetLods/track-jeans.data.ts"),
	"track-joggers": () => import("./streetLods/track-joggers.data.ts"),
	"track-shorts": () => import("./streetLods/track-shorts.data.ts"),
	"bomber-jeans": () => import("./streetLods/bomber-jeans.data.ts"),
	"bomber-joggers": () => import("./streetLods/bomber-joggers.data.ts"),
	"puffer-jeans": () => import("./streetLods/puffer-jeans.data.ts"),
	"puffer-joggers": () => import("./streetLods/puffer-joggers.data.ts"),
	"varsity-jeans": () => import("./streetLods/varsity-jeans.data.ts"),
	"varsity-joggers": () => import("./streetLods/varsity-joggers.data.ts"),
	"denim-jeans": () => import("./streetLods/denim-jeans.data.ts"),
	"denim-joggers": () => import("./streetLods/denim-joggers.data.ts"),
	"vest-jeans": () => import("./streetLods/vest-jeans.data.ts"),
	"vest-joggers": () => import("./streetLods/vest-joggers.data.ts"),
};
// (The pair he is in: which of a top with a bottom, as they are counted.)
export const streetPair = (k: number) =>
	`${STREET_TOPS[Math.floor(k / STREET_BOTTOMS.length)]!}-${STREET_BOTTOMS[k % STREET_BOTTOMS.length]!}` as const;
