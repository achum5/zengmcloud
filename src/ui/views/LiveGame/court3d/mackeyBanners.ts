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

// Opening night, 2025–26. Tournament wins are separate honors even
// when the regular season also ended in a championship (2023).
const league = [
	1911, 1912, 1921, 1922, 1926, 1928, 1930, 1932, 1934, 1935, 1936,
	1938, 1940, 1969, 1979, 1984, 1987, 1988, 1994, 1995, 1996, 2010,
	2017, 2019, 2023, 2024,
];
const honors = [
	...league.map(year => ({ year, tournament: false })),
	...[2009, 2023].map(year => ({ year, tournament: true })),
].sort((a, b) => a.year - b.year);

export const mackeyConference = (): BannerFace[] =>
	honors.map(({ year, tournament }, i) => {
		// Two tiers beside each far corner screen. Positive y faces court.
		const slot = i % 7;
		const top = slot < 4;
		const column = top ? slot - 1.5 : slot - 5;
		const yaw = ([-56, -34, 34, 56][Math.floor(i / 7)]! * Math.PI) / 180;
		const offset = column * 3.9;
		return {
			shape: "long",
			scale: 0.55,
			back: "#101010",
			mount: {
				x: 47 + 135 * Math.sin(yaw) + offset * Math.cos(yaw),
				y: 25 - 135 * Math.cos(yaw) + offset * Math.sin(yaw),
				z: top ? 68 : 58,
				yaw,
			},
			paint(ctx, px) {
				ctx.scale(px, px);
				const gold = "#cfb991";
				ctx.fillStyle = "#101010";
				ctx.fillRect(0, 0, 100, 260);
				ctx.textAlign = "center";
				ctx.textBaseline = "middle";
				const line = (text: string, y: number, size: number, color: string) => {
					ctx.fillStyle = color;
					ctx.font = `900 ${size}px sans-serif`;
					ctx.fillText(text, 50, y, 90);
				};
				line("PURDUE", 38, 29, gold);
				line("BASKETBALL", 60, 12, gold);
				line("MEN’S", 99, 24, "#fff");
				line("BIG TEN", 127, 24, "#fff");
				line("CHAMPS", 155, 24, "#fff");
				line(String(year), 211, 41, gold);
				if (tournament) {
					ctx.fillStyle = gold;
					ctx.fillRect(0, 236, 100, 24);
					line("TOURNAMENT", 248, 13, "#101010");
				}
			},
		};
	});
