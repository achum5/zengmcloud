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
					// Orange basketball and linked numerals on the 1980 cloth.
					const orange = "#e45734";
					line("NCAA", 12, 17, orange);
					ctx.strokeStyle = orange;
					ctx.lineWidth = 2;
					ctx.beginPath();
					ctx.arc(32, 32, 11, 0, 2 * Math.PI);
					ctx.moveTo(24, 40);
					ctx.lineTo(40, 24);
					ctx.moveTo(21, 30);
					ctx.quadraticCurveTo(34, 32, 34, 43);
					ctx.moveTo(30, 21);
					ctx.quadraticCurveTo(32, 33, 43, 34);
					ctx.stroke();
					ctx.fillStyle = orange;
					ctx.font = "bold 24px sans-serif";
					ctx.fillText("80", 59, 32);
				} else if (year === 2024) {
					// Simplified tournament shield from the unveiling still.
					ctx.beginPath();
					ctx.moveTo(28, 5);
					ctx.lineTo(72, 5);
					ctx.lineTo(70, 36);
					ctx.lineTo(50, 44);
					ctx.lineTo(30, 36);
					ctx.closePath();
					ctx.fillStyle = "#142646";
					ctx.fill();
					ctx.lineWidth = 2;
					ctx.strokeStyle = "#cf6847";
					ctx.stroke();
					line("FINAL", 17, 11, "#ffffff");
					line("FOUR", 29, 11, "#ffffff");
				} else {
					line("NCAA", 24, 18, "#ffffff");
				}
				line(year === 1932 ? "NATIONAL" : "FINAL", 62, 27);
				line(year === 1932 ? "CHAMPIONS" : "FOUR", 88, 27);
				line("MEN’S BASKETBALL", 106, 8, "#ffffff");
				ctx.fillStyle = gold;
				ctx.fillRect(0, 114, 100, 36);
				const finalist = year === 1969 || year === 2024;
				if (finalist) line("NATIONAL FINALIST", 120, 8, "#142646");
				line(String(year), finalist ? 137 : 132, finalist ? 23 : 29, black);
			},
		}));
