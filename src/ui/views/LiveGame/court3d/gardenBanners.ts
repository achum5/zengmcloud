import type { BannerFace } from "./bannerStyle.ts";
import { gardenLetters } from "./gardenCourt.ts";

// Nov 15 Syracuse baseline view. Keep the dark central bay clear.
// Distances estimated from the existing fan roof and six-foot cloth.
const numbers = ["10", "12", "15", "15", "19", "22", "24", "33", "613"];
export const gardenBanners = (): BannerFace[] =>
	[...numbers, ...Array<string>(6).fill("")].map((number, i) => {
		const angle = ((number ? -12 + i : 6 + i - numbers.length) * 7) / 110;
		const back = number ? "#faf8ee" : "#ba0c2f";
		return {
			shape: "rect",
			scale: 1,
			back,
			mount: {
				x: 47 - 110 * Math.cos(angle),
				y: 25 - 110 * Math.sin(angle),
				z: 73.5,
				yaw: angle - Math.PI / 2,
			},
			paint(ctx, px) {
				ctx.scale(px, px);
				ctx.fillStyle = back;
				ctx.fillRect(0, 0, 100, 150);
				if (number) {
					ctx.strokeStyle = "#1d428a";
					ctx.lineWidth = 4;
					ctx.strokeRect(3, 3, 94, 144);
					ctx.fillStyle = "#1d428a";
					ctx.font = "bold 19px sans-serif";
					ctx.fillText("KNICKS", 50, 23, 86);
					ctx.fillStyle = "#ed6828";
					ctx.font = "bold 68px sans-serif";
					ctx.fillText(number, 50, 78, 88);
				} else {
					ctx.translate(50, 55);
					ctx.scale(0.88, 0.88);
					ctx.transform(1, 0, -0.16, 1, -42, -50);
					ctx.fillStyle = "#fff";
					ctx.strokeStyle = back;
					ctx.lineWidth = 2;
					for (const d of gardenLetters) {
						const path = new Path2D(d);
						ctx.fill(path);
						ctx.stroke(path);
					}
				}
			},
		};
	});
