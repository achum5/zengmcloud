import type { BannerFace } from "./bannerStyle.ts";

// Men's national honors through opening night 2025. Keep the pre-NCAA
// championship distinct from tournament appearances (see mackey.md).
export const mackeyBanners = (titles: readonly number[]): BannerFace[] =>
	[1932, 1969, 1980, 2024]
		.filter(year => !titles.includes(year))
		.map(year => ({
			shape: "rect",
			scale: 1,
			back: "#111111",
			paint(ctx, px) {
				ctx.scale(px, px);
				const gold = "#cfb991";
				const black = "#111111";
				ctx.fillStyle = black;
				ctx.fillRect(0, 0, 100, 150);
				ctx.textAlign = "center";
				ctx.textBaseline = "middle";
				const line = (word: string, y: number, size: number, color = gold) => {
					ctx.fillStyle = color;
					ctx.font = "900 " + size + "px sans-serif";
					ctx.fillText(word, 50, y, 92);
				};
				if (year === 1932) {
					line("P", 29, 44);
				} else if (year === 1980) {
					line("NCAA", 15, 16, "#e45734");
					line("80", 34, 24, "#e45734");
				} else {
					line("NCAA", 24, 18, "#ffffff");
				}
				line(year === 1932 ? "NATIONAL" : "FINAL", 62, 27);
				line(year === 1932 ? "CHAMPIONS" : "FOUR", 88, 27);
				line("MEN’S BASKETBALL", 106, 8, "#ffffff");
				ctx.fillStyle = gold;
				ctx.fillRect(0, 114, 100, 36);
				const finalist = year === 1969 || year === 2024;
				if (finalist) line("NATIONAL FINALIST", 120, 8, black);
				line(String(year), finalist ? 137 : 132, finalist ? 23 : 29, black);
			},
		}));
