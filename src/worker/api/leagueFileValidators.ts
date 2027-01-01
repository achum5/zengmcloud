import type { ValidateFunction } from "ajv";
import Ajv from "ajv";
import schema from "../../../build/files/league-schema.json";
import { CUMULATIVE_OBJECTS } from "../core/league/leagueFileObjects.ts";
import { helpers } from "../util/index.ts";
import type { LeagueFileKey } from "./leagueFileUpload.ts";

// We have one big JSON Schema file for everything, but we need to run it on individual objects as they stream though. So break it up into parts.
export const makeValidators = () => {
	const ajv = new Ajv({
		allErrors: true,
		verbose: true,
	});

	const validators: Record<
		string,
		{
			required: boolean;
			validate: ValidateFunction;
		}
	> = {};

	const baseSchema = {
		$schema: schema.$schema,
		$id: schema.$id,

		// Used in some parts
		definitions: schema.definitions,

		// These don't matter
		title: "",
		description: "",
	};

	const parts = helpers.keys(schema.properties) satisfies LeagueFileKey[];

	for (const part of parts) {
		const cumulative = CUMULATIVE_OBJECTS.has(part);

		const subset = cumulative
			? schema.properties[part]
			: (schema.properties[part] as any).items;

		const partSchema = {
			...baseSchema,
			$id: `${baseSchema.$id}#${part}`,
			...subset,
		};
		validators[part] = {
			required: schema.required.includes(part),
			validate: ajv.compile(partSchema),
		};
	}

	return validators;
};
