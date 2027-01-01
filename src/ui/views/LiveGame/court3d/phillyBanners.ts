import type { BannerFace } from "./bannerStyle.ts";

// House honors stay out of Villanova's simulated history. See philly.md.
const numbers = [
	["HAL", "GREER", "15"],
	["BILLY", "CUNNINGHAM", "32"],
	["BOBBY", "JONES", "24"],
	["JULIUS", "ERVING", "6"],
	["WILT", "CHAMBERLAIN", "13"],
	["MAURICE", "CHEEKS", "10"],
	["CHARLES", "BARKLEY", "34"],
	["ALLEN", "IVERSON", "3"],
	["DOLPH", "SCHAYES", "4"],
	["MOSES", "MALONE", "2"],
] as const;
const blue = "#003da5";
const red = "#c8102e";
const white = "#fafafa";

const cloth = (back: string, top: string, second: string, value: string): BannerFace => {
	const number = back === white;
	const ink = number ? blue : white;
	return {
		number,
		shape: "rect",
		scale: 1,
		back,
		paint(ctx, px) {
			ctx.scale(px, px);
			ctx.fillStyle = back;
			ctx.fillRect(0, 0, 100, 150);
			ctx.strokeStyle = number ? red : white;
			ctx.lineWidth = 2;
			ctx.strokeRect(4, 4, 92, 142);
			ctx.fillStyle = ink;
			ctx.textAlign = "center";
			ctx.textBaseline = "middle";
			ctx.font = "bold 15px sans-serif";
			ctx.fillText(top, 50, 18, 86);
			ctx.fillText(second, 50, 34, 86);
			ctx.font = number ? "bold 64px sans-serif" : "bold 24px sans-serif";
			ctx.fillText(value, 50, 75, 85);
			ctx.font = "bold 21px serif";
			if (number) ctx.fillStyle = red;
			ctx.fillText("76", 50, 117);
			ctx.fillStyle = ink;
			ctx.font = "italic bold 10px serif";
			ctx.fillText("Philadelphia 76ers", 50, 136, 86);
		},
	};
};

export const phillyBanners = (): BannerFace[] => [
	...["1976-77", "1979-80"].map(year => cloth(red, "EASTERN CONFERENCE", "CHAMPIONS", year)),
	...["1954-55", "1966-67", "1982-83"].map(year => cloth(blue, "NBA", "CHAMPIONS", year)),
	...["1981-82", "1982-83", "2000-01"].map(year => cloth(red, "EASTERN CONFERENCE", "CHAMPIONS", year)),
	...numbers.map(([first, last, n]) => cloth(white, first, last, n)),
];
