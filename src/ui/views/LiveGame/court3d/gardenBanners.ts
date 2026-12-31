import type { BannerFace } from "./bannerStyle.ts";
import { gardenLetters } from "./gardenCourt.ts";

// Read from the court. Leave a gap for the flag after 1971-72.
const retired = [
	["FRAZIER", "10"], ["BARNETT", "12"], ["MONROE", "15"],
	["McGUIRE", "15"], ["REED", "19"], ["DEBUSSCHERE", "22"],
	["BRADLEY", "24"], ["EWING", "33"], ["HOLZMAN", "613"],
] as const;
const titles = [
	["1969-70", "WORLD"], ["1972-73", "WORLD"], ["2025-26", "WORLD"],
	["1950-51", "EASTERN DIVISION"], ["1951-52", "EASTERN DIVISION"],
	["1952-53", "EASTERN DIVISION"], ["1970-71", "ATLANTIC DIVISION"],
	["1971-72", "EASTERN CONFERENCE"], ["1988-89", "ATLANTIC DIVISION"],
	["1992-93", "ATLANTIC DIVISION"], ["1993-94", "ATLANTIC DIVISION"],
	["1993-94", "EASTERN CONFERENCE"],
] as const;

export const gardenBanners = (): BannerFace[] =>
	Array.from({ length: retired.length + titles.length + 6 }, (_, i) => {
		const jersey = retired[i];
		const title = titles[i - retired.length];
		const slot = i + (i >= retired.length + 8 ? 1 : 0);
		const angle = ((slot - 15) * 7) / 110;
		const back = jersey ? "#faf8ee" : title ? "#153778" : "#ba0c2f";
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
				if (jersey) {
					ctx.fillStyle = "#162b56";
					ctx.font = "bold 18px serif";
					ctx.fillText(jersey[0], 50, 21, 89);
					ctx.fillStyle = "#ed6828";
					ctx.strokeStyle = "#162b56";
					ctx.lineWidth = 2;
					ctx.font = "bold 68px serif";
					ctx.strokeText(jersey[1], 50, 74, 88);
					ctx.fillText(jersey[1], 50, 74, 88);
					ctx.font = "bold 24px serif";
					ctx.strokeText("KNICKS", 50, 127, 89);
					ctx.fillText("KNICKS", 50, 127, 89);
				} else if (title) {
					// Simplified ball and lettering at cloth texture resolution.
					ctx.fillStyle = "#ed6828";
					ctx.strokeStyle = "#101c36";
					ctx.lineWidth = 2;
					ctx.beginPath();
					ctx.arc(50, 42, 17, 0, Math.PI * 2);
					ctx.fill();
					ctx.moveTo(33, 42);
					ctx.lineTo(67, 42);
					ctx.moveTo(50, 25);
					ctx.lineTo(50, 59);
					ctx.stroke();
					ctx.font = "bold 18px sans-serif";
					ctx.fillText("KNICKS", 50, 16, 83);
					ctx.fillStyle = "#fff";
					ctx.font = "bold 23px sans-serif";
					ctx.fillText(title[0], 50, 77, 90);
					ctx.font = "bold 15px sans-serif";
					const lines = title[1].split(" ");
					lines.forEach((line, n) => ctx.fillText(line, 50, 98 + 17 * n, 90));
					ctx.fillText("CHAMPIONS", 50, 98 + 17 * lines.length, 92);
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
