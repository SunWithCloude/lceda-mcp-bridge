import process from 'node:process';
import esbuild from 'esbuild';

import common from './esbuild.common.ts';

async function main() {
	await esbuild.build(common);
}

main().catch((err) => {
	console.error(err);
	process.exit(1);
});
