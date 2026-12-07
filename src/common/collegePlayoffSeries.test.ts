import { expect, test } from "vitest";
import { parseCollegeTourneyPage } from "./collegePlayoffSeries.ts";

test("national tournament page: a projected bracket's edition, else the real page", () => {
	expect(parseCollegeTourneyPage("projection_4")).toEqual({
		kind: "national",
		edition: 4,
	});
	expect(parseCollegeTourneyPage(undefined)).toEqual({ kind: "national" });
	expect(parseCollegeTourneyPage("invitational")).toEqual({ kind: "second" });
	expect(parseCollegeTourneyPage("conf_3")).toEqual({ kind: "conf", id: 3 });
});
