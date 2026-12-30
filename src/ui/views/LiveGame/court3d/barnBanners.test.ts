import { expect, test } from "vitest";
import { realBannersSchema } from "../../../../common/realBanners.ts";
import type { ArenaLooks } from "../../../../common/types.ts";
import { bannersHung } from "./arena.ts";
import { barnBannerLooks, styledBanners } from "./bannerStyle.ts";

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
	expect(looks.retired).toBe(night.retired);
	expect(looks.titles).toBe(night.titles);
});
