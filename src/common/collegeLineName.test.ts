import { assert, test } from "vitest";
import { collegeLineName } from "./college.ts";

test("a school's College line is its region, not its nickname", () => {
	const schools = [
		{ region: "Georgia", name: "Bulldogs" },
		{ region: "Gonzaga", name: "Bulldogs" },
		{ region: "UConn", name: "Huskies" },
	];
	assert.strictEqual(collegeLineName(schools, 0), "Georgia");
	assert.strictEqual(collegeLineName(schools, 1), "Gonzaga");
	assert.strictEqual(collegeLineName(schools, 2), "UConn");
	assert.strictEqual(collegeLineName(schools, 3), undefined);
});

test("schools sharing a region (built-in schools in one town) keep their nicknames", () => {
	const schools = [
		{ region: "Tallahassee", name: "Firebirds" },
		{ region: "Tallahassee", name: "Vipers" },
		{ region: "Athens", name: "Bulldogs" },
	];
	assert.strictEqual(collegeLineName(schools, 0), "Tallahassee Firebirds");
	assert.strictEqual(collegeLineName(schools, 1), "Tallahassee Vipers");
	assert.strictEqual(collegeLineName(schools, 2), "Athens");
});

test("a school with no region goes by its name", () => {
	assert.strictEqual(
		collegeLineName([{ region: "", name: "Gaels" }], 0),
		"Gaels",
	);
});
