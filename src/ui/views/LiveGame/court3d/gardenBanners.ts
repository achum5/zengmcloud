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
	["1998-99", "EASTERN CONFERENCE"], ["2012-13", "ATLANTIC DIVISION"],
] as const;

// Opposite baseline, from the St. John's anthem photograph.
const sweaters = [
	["GIACOMIN", "1"], ["LEETCH", "2"], ["HOWELL", "3"], ["GILBERT", "7"],
	["BATHGATE", "9"], ["GRAVES", "9"], ["HADFIELD", "11"], ["MESSIER", "11"],
	["RATELLE", "19"], ["LUNDQVIST", "30"], ["RICHTER", "35"],
] as const;
const hockey = [
	["1927-28", "STANLEY CUP"], ["1932-33", "STANLEY CUP"],
	["1939-40", "STANLEY CUP"], ["1993-94", "STANLEY CUP"],
	["1926-27", "AMERICAN DIVISION"], ["1931-32", "AMERICAN DIVISION"],
	["1941-42", "REGULAR SEASON"], ["1989-90", "PATRICK DIVISION"],
	["1991-92", "PATRICK DIVISION"], ["1991-92", "REGULAR SEASON"],
	["1993-94", "ATLANTIC DIVISION"], ["1993-94", "REGULAR SEASON"],
	["2011-12", "ATLANTIC DIVISION"], ["2013-14", "EASTERN CONFERENCE"],
	["2014-15", "METROPOLITAN DIVISION"], ["2014-15", "REGULAR SEASON"],
	["2023-24", "METROPOLITAN DIVISION"], ["2023-24", "REGULAR SEASON"],
] as const;

const rangersEnd = (): BannerFace[] =>
	Array.from({ length: sweaters.length + hockey.length }, (_, i) => {
		const angle = Math.PI + ((i - 14) * 7) / 110;
		const jersey = sweaters[i];
		const back = jersey ? "#faf8ee" : "#113d89";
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
					ctx.fillStyle = "#113d89";
					ctx.font = "bold 18px sans-serif";
					ctx.fillText(jersey[0], 50, 22, 92);
					ctx.font = "bold 78px sans-serif";
					ctx.fillText(jersey[1], 53, 78, 86);
					ctx.fillStyle = "#c62242";
					ctx.fillText(jersey[1], 49, 74, 86);
					for (const y of [120, 130, 140]) {
						ctx.fillStyle = y === 130 ? "#c62242" : "#113d89";
						ctx.fillRect(0, y, 100, 7);
					}
					return;
				}
				const [season, honor] = hockey[i - sweaters.length]!;
				ctx.fillStyle = "#fff";
				ctx.beginPath();
				ctx.moveTo(23, 6);
				ctx.lineTo(77, 6);
				ctx.lineTo(77, 45);
				ctx.lineTo(50, 54);
				ctx.lineTo(23, 45);
				ctx.fill();
				ctx.fillStyle = "#c62242";
				ctx.fillRect(26, 9, 48, 12);
				ctx.fillStyle = back;
				ctx.font = "bold 10px sans-serif";
				ctx.fillText("RANGERS", 50, 33, 46);
				ctx.fillStyle = "#fff";
				ctx.font = "bold 21px sans-serif";
				ctx.fillText(season, 50, 70, 92);
				ctx.font = "bold 15px sans-serif";
				[...honor.split(" "), "CHAMPIONS"].forEach((word, n) =>
					ctx.fillText(word, 50, 94 + 18 * n, 92),
				);
			},
		};
	});

export const gardenBanners = (): BannerFace[] =>
	Array.from({ length: retired.length + titles.length + 6 }, (_, i): BannerFace => {
		const jersey = retired[i];
		const title = titles[i - retired.length];
		// In the Nov 15 end view the first red cloth is about four
		// pitches beyond the last blue one. Keep the intervening bay open.
		const slot = i + (i >= retired.length + 8 ? 1 : 0) + (jersey || title ? 0 : 3);
		const angle = ((slot - 16) * 7) / 110;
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
	}).concat(rangersEnd());
