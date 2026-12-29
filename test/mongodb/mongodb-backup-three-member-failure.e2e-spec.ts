import { randomUUID } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { GenericContainer, StartedTestContainer } from 'testcontainers';
import { startMongoBackupThreeMemberFixture } from './mongodb-backup-three-member-fixture';

describe('three-member fixture failed start ownership', () => {
  jest.setTimeout(120_000);

  it.each([1, 2])(
    'cleans up after start %i rejects after Docker created it',
    async (failureAt) => {
      const nonce = randomUUID();
      const label = `backup-fixture-repro=${nonce}`;
      const original = Object.getOwnPropertyDescriptor(
        GenericContainer.prototype,
        'start',
      )?.value as (this: GenericContainer) => Promise<StartedTestContainer>;
      const originalLabels = Object.getOwnPropertyDescriptor(
        GenericContainer.prototype,
        'withLabels',
      )?.value as (
        this: GenericContainer,
        labels: Record<string, string>,
      ) => GenericContainer;
      const fixtureContainers = new WeakSet<GenericContainer>();
      const foreignId = execFileSync(
        'docker',
        [
          'create',
          '--label',
          `kurrentdb.backup-fixture.owner=${randomUUID()}`,
          'mongo:7.0.31@sha256:43fddee7e532a920f3dfdee9e8f4834398c155c26bcb92d790cc1cd3c630fc40',
        ],
        { encoding: 'utf8' },
      ).trim();
      const ids: string[] = [];
      const labelSpy = jest
        .spyOn(GenericContainer.prototype, 'withLabels')
        .mockImplementation(function (this: GenericContainer, labels) {
          if ('kurrentdb.backup-fixture.owner' in labels) {
            fixtureContainers.add(this);
          }

          return Reflect.apply<
            GenericContainer,
            [Record<string, string>],
            GenericContainer
          >(originalLabels, this, [labels]);
        });
      const spy = jest
        .spyOn(GenericContainer.prototype, 'start')
        .mockImplementation(async function (this: GenericContainer) {
          if (!fixtureContainers.has(this)) {
            return Reflect.apply<
              GenericContainer,
              [],
              Promise<StartedTestContainer>
            >(original, this, []);
          }

          this.withLabels({ 'backup-fixture-repro': nonce });
          const container = await Reflect.apply<
            GenericContainer,
            [],
            Promise<StartedTestContainer>
          >(original, this, []);

          ids.push(container.getId());

          if (ids.length === failureAt) {
            throw new Error('injected rejection after create');
          }

          return container;
        });

      try {
        await expect(startMongoBackupThreeMemberFixture()).rejects.toThrow(
          'injected rejection after create',
        );
        const remaining = execFileSync(
          'docker',
          ['ps', '-aq', '--no-trunc', '--filter', `label=${label}`],
          { encoding: 'utf8' },
        ).trim();

        expect(ids).toHaveLength(failureAt);
        expect(remaining).toBe('');
        expect(
          execFileSync(
            'docker',
            ['inspect', '--format', '{{.Id}}', foreignId],
            {
              encoding: 'utf8',
            },
          ).trim(),
        ).toBe(foreignId);
      } finally {
        spy.mockRestore();
        labelSpy.mockRestore();

        if (ids.length) {
          const owned = execFileSync(
            'docker',
            ['ps', '-aq', '--no-trunc', '--filter', `label=${label}`],
            { encoding: 'utf8' },
          )
            .trim()
            .split('\n');

          for (const id of ids.reverse()) {
            if (owned.includes(id)) {
              execFileSync('docker', ['rm', '-f', id]);
            }
          }
        }

        execFileSync('docker', ['rm', '-f', foreignId]);
      }
    },
  );
});
