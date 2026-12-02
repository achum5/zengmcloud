import { describe, expect, test } from "vitest";
import { FOLDER } from "../lib/rolldownConfig.ts";
import { KEPT_FILENAME } from "./keepOldFiles.ts";
import {
	DAY_MS,
	FOOTBALL_NOW,
	KEPT_PATH,
	liveBuildTime,
	shouldBuild,
} from "./vercelIgnore.ts";

const now = 1_000_000_000_000;
const football = {
	SPORT: "football",
	VERCEL_ENV: "production",
	VERCEL_PROJECT_PRODUCTION_URL: "fbgmcloud.vercel.app",
};

describe("vercelIgnore", () => {
	test("reads the same kept.json the build writes", () => {
		expect(KEPT_PATH).toBe(`${FOLDER}/${KEPT_FILENAME}`);
	});

	test("basketball always builds, previews too", () => {
		for (const VERCEL_ENV of ["production", "preview"]) {
			expect(
				shouldBuild(
					{
						VERCEL_ENV,
						VERCEL_PROJECT_PRODUCTION_URL: "bbgmcloud.vercel.app",
					},
					now,
					now,
				),
			).toBe(true);
		}
	});

	test("football builds about once a day", () => {
		expect(shouldBuild(football, now, now - 60_000)).toBe(false);
		expect(shouldBuild(football, now, now - DAY_MS + 60_000)).toBe(false);
		expect(shouldBuild(football, now, now - DAY_MS)).toBe(true);
		// Live site unknown: build.
		expect(shouldBuild(football, now, undefined)).toBe(true);
	});

	test("football is known without SPORT too", () => {
		const { SPORT: _, ...noSport } = football;
		expect(shouldBuild(noSport, now, now)).toBe(false);
		expect(
			shouldBuild(
				{ VERCEL_ENV: "preview", VERCEL_URL: "fbgmcloud-abc.vercel.app" },
				now,
				undefined,
			),
		).toBe(false);
	});

	test("no football previews; the commit tag builds now", () => {
		expect(
			shouldBuild({ ...football, VERCEL_ENV: "preview" }, now, undefined),
		).toBe(false);
		expect(
			shouldBuild(
				{ ...football, VERCEL_GIT_COMMIT_MESSAGE: `Fix punts ${FOOTBALL_NOW}` },
				now,
				now,
			),
		).toBe(true);
	});

	test("the live build's time is the newest in its kept.json", () => {
		expect(liveBuildTime({ files: { "a.js": 5, "b.js": 9, "c.js": 7 } })).toBe(
			9,
		);
		expect(liveBuildTime({ files: {} })).toBe(undefined);
		expect(liveBuildTime(undefined)).toBe(undefined);
		expect(liveBuildTime("<html>")).toBe(undefined);
	});
});
