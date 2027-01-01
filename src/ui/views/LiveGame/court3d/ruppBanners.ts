import type { BannerFace } from "./bannerStyle.ts";

// One result per trip to the national semifinals. See rupp.md.
const honors = [
	[1942, "FINAL FOUR"],
	[1948, "CHAMPION"],
	[1949, "CHAMPION"],
	[1951, "CHAMPION"],
	[1958, "CHAMPION"],
	[1966, "RUNNER UP"],
	[1975, "RUNNER UP"],
	[1978, "CHAMPION"],
	[1984, "FINAL FOUR"],
	[1993, "FINAL FOUR"],
	[1996, "CHAMPION"],
	[1997, "RUNNER UP"],
	[1998, "CHAMPION"],
	[2011, "FINAL FOUR"],
	[2012, "CHAMPION"],
	[2014, "RUNNER UP"],
	[2015, "FINAL FOUR"],
] as const;

export const ruppBanners = (titles: readonly number[]): BannerFace[] =>
	honors
		.filter(([year]) => !titles.includes(year))
		.map(([year, result]) => ({
			shape: "rect",
			scale: 1,
			back: "#0033a0",
			paint(ctx, px) {
				ctx.scale(px, px);
				ctx.fillStyle = "#0033a0";
				ctx.fillRect(0, 0, 100, 150);
				ctx.strokeStyle = "#fff";
				ctx.lineWidth = 2;
				ctx.strokeRect(3, 3, 94, 144);
				ctx.fillStyle = "#fff";
				ctx.textAlign = "center";
				ctx.textBaseline = "middle";
				const column = (word: string, x: number) => {
					const step = 132 / word.length;
					ctx.font = "bold " + Math.min(step, 29) + "px serif";
					for (const [i, letter] of [...word].entries()) {
						ctx.fillText(letter, x, 9 + (i + 0.5) * step, 25);
					}
				};
				column("NCAA", 20);
				column(result, 50);
				column(String(year), 80);
			},
		}));
