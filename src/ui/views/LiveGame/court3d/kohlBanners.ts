import type { BannerFace } from "./bannerStyle.ts";
import { motionW } from "./kohl.ts";

// Fixed historical displays on the shared Blender wide cloth. Keep the
// corresponding bay open when a league supplies its own version.
export const kohlBanners = (
	titles: readonly number[],
	retired: readonly { number: string | number }[],
): BannerFace[] => {
	const faces: BannerFace[] = [];
	const red = "#bf0712";
	const cloth = (slot: number, paint: (ctx: Parameters<BannerFace["paint"]>[0]) => void, white = false) => {
		faces.push({
			shape: "wide",
			scale: 1.36,
			back: white ? "#fff" : red,
			mount: { x: 47 + (slot - 3.5) * 17, y: -36, z: 76, yaw: 0 },
			paint(ctx, px) {
				ctx.scale(px, px);
				ctx.fillStyle = white ? red : "#fff";
				ctx.fillRect(0, 0, 100, 62);
				ctx.fillStyle = white ? "#fff" : red;
				ctx.fillRect(4, 4, 92, 54);
				ctx.fillStyle = white ? red : "#fff";
				ctx.textAlign = "center";
				ctx.textBaseline = "middle";
				paint(ctx);
			},
		});
	};
	if (!titles.includes(1941)) {
		cloth(0, ctx => {
			ctx.save();
			ctx.translate(25, 31);
			ctx.scale(1.7, 1.7);
			ctx.lineWidth = 1;
			ctx.strokeStyle = "#fff";
			ctx.stroke(new Path2D(motionW));
			ctx.restore();
			ctx.font = "900 9px sans-serif";
			ctx.fillText("NATIONAL", 68, 15, 50);
			ctx.fillText("CHAMPIONS", 68, 25, 50);
			ctx.font = "900 21px sans-serif";
			ctx.fillText("1941", 68, 43, 50);
		});
	}
	for (const [i, year] of [2000, 2014, 2015].entries()) {
		cloth(i + 1, ctx => {
			ctx.fillStyle = "#192341";
			ctx.font = "italic 900 13px sans-serif";
			ctx.fillText("FINAL", 23, 25, 34);
			ctx.fillText("FOUR", 23, 38, 34);
			ctx.fillStyle = red;
			ctx.font = "900 8px sans-serif";
			ctx.fillText("MEN’S BASKETBALL", 67, 16, 51);
			ctx.fillText(year === 2015 ? "FINALIST" : "FINAL FOUR", 67, 25, 49);
			ctx.font = "900 22px sans-serif";
			ctx.fillText(String(year), 67, 43, 50);
		}, true);
	}
	cloth(4, ctx => {
		ctx.font = "900 20px sans-serif";
		ctx.fillText("BO RYAN", 50, 19, 84);
		ctx.font = "bold 8px sans-serif";
		ctx.fillText("ASSISTANT COACH  1976–1984", 50, 37, 84);
		ctx.fillText("HEAD COACH  2001–2015", 50, 48, 84);
	});
	for (const [i, [name, number]] of ([
		["NICHOLAS", "8"], ["FINLEY", "24"], ["KAMINSKY", "44"],
	] as const).entries()) {
		if (retired.some(r => String(r.number) === number)) continue;
		cloth(i + 5, ctx => {
			ctx.font = "900 14px serif";
			ctx.fillText(name, 50, 16, 82);
			ctx.font = "900 34px serif";
			ctx.fillText(number, 50, 41, 72);
		});
	}
	return faces;
};

// The sideline pair repeats on the other side, with the poles tangent
// to the ring. Banner hardware supplies the suspension cables.
const sidelineFlags = (): BannerFace[] => [
	{
		shape: "wide",
		scale: 1,
		back: "#b31942",
		mount: { x: 35, y: 37, z: 74, yaw: Math.PI / 4 },
		paint(ctx, px) {
			ctx.scale(px, px);
			ctx.fillStyle = "#fff";
			ctx.fillRect(0, 0, 100, 62);
			ctx.fillStyle = "#b31942";
			for (let i = 0; i < 13; i += 2) ctx.fillRect(0, i * 62 / 13, 100, 62 / 13);
			ctx.fillStyle = "#0a3161";
			ctx.fillRect(0, 0, 40, 7 * 62 / 13);
			ctx.fillStyle = "#fff";
			for (let i = 0; i < 9; i++) {
				for (let j = 0; j < 6 - i % 2; j++) {
					ctx.beginPath();
					ctx.arc((j + 0.5 + (i % 2) / 2) * 40 / 6, (i + 1) * 7 * 62 / 130, 1, 0, Math.PI * 2);
					ctx.fill();
				}
			}
		},
	},
	{
		shape: "wide",
		scale: 1,
		back: "#002868",
		mount: { x: 59, y: 37, z: 74, yaw: -Math.PI / 4 },
		paint(ctx, px) {
			ctx.scale(px, px);
			ctx.fillStyle = "#002868";
			ctx.fillRect(0, 0, 100, 62);
			ctx.fillStyle = "#fff";
			ctx.font = "bold 8px sans-serif";
			ctx.textAlign = "center";
			ctx.fillText("WISCONSIN", 50, 11);
			ctx.fillText("1848", 50, 57);
			// Shield silhouette only at arena viewing distance.
			ctx.fillStyle = "#e1b657";
			ctx.beginPath();
			ctx.moveTo(38, 20);
			ctx.lineTo(62, 20);
			ctx.quadraticCurveTo(62, 39, 50, 44);
			ctx.quadraticCurveTo(38, 39, 38, 20);
			ctx.fill();
		},
	},
];

export const kohlFlags = (): BannerFace[] => {
	const pair = sidelineFlags();
	return [
		...pair,
		...pair.map(face => {
			const { x, y, z, yaw } = face.mount!;
			return { ...face, mount: { x: 94 - x, y: 50 - y, z, yaw: yaw + Math.PI } };
		}),
	];
};

// Shared building honors, independent of the basketball league's titles.
// Opposite the basketball row, facing inward. See kohl.md for estimates.
export const kohlHockeyYears = [1973, 1977, 1981, 1983, 1990, 2006] as const;

export const kohlHockey = (): BannerFace[] =>
	kohlHockeyYears.map((year, i) => ({
		shape: "wide",
		scale: 1.36,
		back: "#bf0712",
		mount: { x: 47 - (i - 2.5) * 17, y: 86, z: 76, yaw: Math.PI },
		paint(ctx, px) {
			ctx.scale(px, px);
			ctx.fillStyle = "#fff";
			ctx.fillRect(0, 0, 100, 62);
			ctx.fillStyle = "#bf0712";
			ctx.fillRect(2, 2, 96, 58);
			ctx.fillStyle = "#fff";
			ctx.textAlign = "center";
			ctx.textBaseline = "middle";
			ctx.font = "bold 8px serif";
			ctx.fillText("MEN’S HOCKEY", 50, 10, 86);
			ctx.font = "bold 9px serif";
			ctx.fillText("NATIONAL CHAMPIONS", 50, 21, 88);
			ctx.save();
			ctx.translate(50, 35);
			ctx.fill(new Path2D(motionW));
			ctx.restore();
			ctx.font = "bold 13px serif";
			ctx.fillText(String(year), 50, 51);
		},
	}));
