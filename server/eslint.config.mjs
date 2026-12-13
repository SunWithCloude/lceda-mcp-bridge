import antfu from '@antfu/eslint-config';

export default antfu({
	stylistic: {
		indent: 'tab',
		quotes: 'single',
		semi: true,
	},

	typescript: false,

	ignores: ['node_modules/', '.eslintcache'],
}, {
	// 测试脚本与 CLI：模拟客户端/命令行输出，console 与 process 是正常风格
	files: ['test-smoke.mjs', 'test-real.mjs', 'cli.mjs'],
	rules: {
		'no-console': 'off',
		'node/prefer-global/process': 'off',
		'antfu/no-top-level-await': 'off',
		'ts/no-require-imports': 'off',
	},
});
