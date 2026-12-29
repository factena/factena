import { execFileSync } from 'node:child_process';
import { startMongoBackupThreeMemberFixture } from './mongodb-backup-three-member-fixture';

describe('isolated three-member backup fixtures', () => {
  jest.setTimeout(240_000);

  it('runs two independent replicated sets and removes every owned container', async () => {
    const starts = await Promise.allSettled([
      startMongoBackupThreeMemberFixture(),
      startMongoBackupThreeMemberFixture(),
    ]);
    const fixtures = starts.flatMap((result) =>
      result.status === 'fulfilled' ? [result.value] : [],
    );
    const ids = fixtures.flatMap((fixture) => [
      fixture.networkContainer.getId(),
      ...fixture.members.map((member) => member.container.getId()),
    ]);
    const errors: unknown[] = [];

    try {
      const failed = starts.find((result) => result.status === 'rejected');

      if (failed?.status === 'rejected') {
        throw failed.reason;
      }

      expect(fixtures).toHaveLength(2);
      expect(
        new Set(fixtures.map((fixture) => fixture.replicaSetName)).size,
      ).toBe(2);
      expect(new Set(ids).size).toBe(8);

      for (const fixture of fixtures) {
        const networkId = fixture.networkContainer.getId();

        for (const member of fixture.members) {
          const mode = execFileSync(
            'docker',
            [
              'inspect',
              '--format',
              '{{.HostConfig.NetworkMode}}',
              member.container.getId(),
            ],
            { encoding: 'utf8' },
          ).trim();

          expect(mode).toBe(`container:${networkId}`);
        }
      }

      expect(
        new Set(
          fixtures.flatMap((fixture) =>
            fixture.members.map((member) => member.port),
          ),
        ).size,
      ).toBe(6);

      for (const [index, fixture] of fixtures.entries()) {
        const primary = await fixture.primary();
        const states = await Promise.all(
          fixture.members.map((member) =>
            member.query(async (client) =>
              client.db('admin').command({ hello: 1 }),
            ),
          ),
        );

        expect(states.filter((state) => state.isWritablePrimary)).toHaveLength(
          1,
        );
        expect(states.filter((state) => state.secondary)).toHaveLength(2);
        expect(states[primary].setName).toBe(fixture.replicaSetName);
        await fixture.onPrimary(async (client) =>
          client
            .db('fixture_test')
            .collection('markers')
            .insertOne({ _id: 'marker', owner: index } as never, {
              writeConcern: { w: 'majority', wtimeoutMS: 30000 },
            }),
        );
      }

      for (const [index, fixture] of fixtures.entries()) {
        for (const member of fixture.members) {
          const deadline = Date.now() + 30_000;
          let marker: unknown;

          do {
            marker = await member.query(async (client) =>
              client
                .db('fixture_test')
                .collection('markers')
                .findOne({ _id: 'marker' } as never),
            );

            if (marker) {
              break;
            }

            await new Promise((resolve) => setTimeout(resolve, 200));
          } while (Date.now() < deadline);

          expect(marker).toMatchObject({ _id: 'marker', owner: index });
        }
      }
    } catch (error) {
      errors.push(error);
    } finally {
      const cleanup = await Promise.allSettled(
        fixtures.map((fixture) => fixture.stop()),
      );
      const remaining = execFileSync(
        'docker',
        ['ps', '-a', '--no-trunc', '--format', '{{.ID}}'],
        { encoding: 'utf8' },
      ).split('\n');

      expect(ids.filter((id) => remaining.includes(id))).toEqual([]);

      for (const result of cleanup) {
        if (result.status === 'rejected') {
          errors.push(result.reason as unknown);
        }
      }
    }

    if (errors.length) {
      throw new AggregateError(errors, 'fixture test or cleanup failed');
    }
  });
});
