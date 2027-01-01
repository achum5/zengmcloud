import { expect, test } from "vitest";
import { realBannersSchema } from "../../../../common/realBannersSchema.ts";
import type { ArenaLooks } from "../../../../common/types.ts";
import { bannersHung } from "./arena.ts";
import { bannerLogoURLs, barnBannerLooks, barnWall, styledBanners } from "./bannerStyle.ts";

const night = {
	titles: [2025],
	retired: [{ number: "34", last: "Burton" }],
} as ArenaLooks;

test("The Barn styles existing numbers once and retains championship banners", () => {
	const looks = barnBannerLooks(night, "barn", 0, 2027)!;
	expect(realBannersSchema.safeParse(looks.bannerStyle).success).toBe(true);
	const faces = styledBanners(looks, undefined, new Map());
	const hung = bannersHung(undefined, looks, undefined, {
		faces,
		kinds: new Set(["retired"]),
	});
	expect(hung.map(f => f.shape)).toEqual(["notch", "swallow"]);
	expect(night.bannerStyle).toBeUndefined();
});

test("The Barn respects venue overrides, eras and empty rafters", () => {
	for (const extra of [{ site: {} }, { own: {} }, { bannerStyle: {} }, { retired: [] }]) {
		const arena = { ...night, ...extra } as ArenaLooks;
		expect(barnBannerLooks(arena, "barn", 0, 2027)).toBe(arena);
	}
	expect(barnBannerLooks(night, "barn", undefined, 2027)).toBe(night);
	expect(barnBannerLooks(night, "barn", 0, 2025)).toBe(night);
	expect(barnBannerLooks(night, "other", 0, 2027)).toBe(night);
});

test("2025–26 Minnesota separates player panels from gold tournament banners", () => {
	const looks = barnBannerLooks(night, "barn", 24, 2026)!;
	expect(realBannersSchema.safeParse(looks.bannerStyle).success).toBe(true);
	expect(looks.bannerStyle?.retired?.shape).toBe("tall");
	expect(looks.retired).toEqual(night.retired);
	expect(looks.titles).toBe(night.titles);
});

test("the Barn flag hangs between player panels even without titles", () => {
	const looks = barnBannerLooks(night, "barn", 24, 2026)!;
	const [panel] = styledBanners(looks, undefined, new Map());
	const faces = barnWall([panel!, panel!]);
	expect(faces.map(f => f.rise ?? 0)).toEqual([0, 9, 0]);
	expect(faces[1]!.scale * 12 - faces[1]!.rise!).toBe(12);
	expect(barnWall([])).toHaveLength(1);
});

test("Barn panels load only the retired player's own photo", () => {
	const retired = [
		{ number: "34", imgURL: "team", portraitURL: "player" },
		{ number: "12", imgURL: "team" },
	];
	const looks = barnBannerLooks({ ...night, retired }, "barn", 24, 2026)!;
	expect(bannerLogoURLs(looks, undefined)).toEqual(["player"]);
	expect(looks.retired[1]?.imgURL).toBeUndefined();
	expect(retired[0]?.imgURL).toBe("team");
});
