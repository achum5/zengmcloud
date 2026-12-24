import { assert, describe, test } from "vitest";
import {
	configFrom,
	inviteLink,
	newLeagueCode,
	packConfig,
	readInvite,
	unpackConfig,
} from "./leagueInvite.ts";

const config = configFrom("bbgm-abc", "AIzaKey_-1", "1:123456:web:0a1b2c");
const code = "brisk-falcon-482-x1y2z3";

describe("an online league's link", () => {
	test("is read back, alone or in the message it came in", () => {
		const link = inviteLink("https://play.example.com", { code, config });
		assert.strictEqual(
			link,
			`https://play.example.com/join#${code}~bbgm-abc~AIzaKey_-1~1:123456:web:0a1b2c`,
		);
		for (const text of [
			link,
			`Join my league!\n${link}\n`,
			link.split("#")[1]!,
		]) {
			assert.deepEqual(readInvite(text), { code, config });
		}
	});

	test("carries a project whose addresses can't be worked out", () => {
		const odd = { ...config, authDomain: "auth.example.com" };
		const link = inviteLink("https://play.example.com", { code, config: odd });
		assert.deepEqual(readInvite(link), { code, config: odd });
	});

	test("from before there were roles can have keys at its end", () => {
		const link = inviteLink("https://play.example.com", { code, config });
		assert.deepEqual(readInvite(`${link}~0a1b2c`), {
			code,
			config,
			commissionerKey: "0a1b2c",
		});
		assert.deepEqual(readInvite(`${link}~~3d4e5f`), {
			code,
			config,
			deviceKey: "3d4e5f",
		});
		assert.deepEqual(readInvite(`${link}~0a1b2c~3d4e5f`), {
			code,
			config,
			commissionerKey: "0a1b2c",
			deviceKey: "3d4e5f",
		});
		assert.isUndefined(readInvite(`${link}~more~and~yet`));
	});

	test("has nobody's keys in it", () => {
		const theirs = { code, config, commissionerKey: "0a1b2c", deviceKey: "3d" };
		assert.strictEqual(
			inviteLink("https://play.example.com", theirs),
			inviteLink("https://play.example.com", { code, config }),
		);
	});

	test("of the game's own project is the code alone", () => {
		const link = inviteLink("https://play.example.com", { code: "smith 1" });
		assert.deepEqual(readInvite(link), { code: "smith 1" });
		assert.deepEqual(readInvite("smith-dynasty"), { code: "smith-dynasty" });
	});

	test("anything else isn't one", () => {
		for (const text of [
			"",
			"see you at 8",
			"https://play.example.com/l/1/roster",
			"https://play.example.com/join#",
			`${code}~bbgm-abc`,
			"zgm1:nonsense",
		]) {
			assert.isUndefined(readInvite(text), text);
		}
	});
});

test("a project set up by the script comes back in its address", () => {
	assert.deepEqual(unpackConfig(packConfig(config)), config);
	assert.isUndefined(unpackConfig("bbgm-abc~key"));
});

test("a league's code can't be guessed", () => {
	const codes = new Set(Array.from({ length: 50 }, newLeagueCode));
	assert.strictEqual(codes.size, 50);
	for (const each of codes) {
		assert.match(each, /^(?:[a-z]+-){2}\d{3}-[\da-z]{10}$/);
		assert.deepEqual(readInvite(each), { code: each });
	}
});
