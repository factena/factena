import { validName, type Backend } from './command.js';
export const owner = 'kcli.dev/owner';
export const storage = 'kcli.dev/backend';
export const prefix = 'kcli-env-';
export type Metadata = {
  name: string;
  uid: string;
  labels?: Record<string, string>;
  annotations?: Record<string, string>;
  deletionTimestamp?: string;
};

export function identity(
  meta: Metadata,
  name: string,
  expected?: Backend,
): { backend: Backend; uid: string; image?: string } {
  const backend = meta.labels?.[storage];

  if (
    !validName(name) ||
    meta.name !== prefix + name ||
    !meta.uid ||
    meta.deletionTimestamp ||
    meta.labels?.[owner] !== 'env-v1' ||
    (backend !== 'postgres' && backend !== 'mongodb') ||
    (expected && backend !== expected)
  ) {
    throw new Error(
      `Namespace ${meta.name}: ownership, state or backend mismatch; refusing operation`,
    );
  }

  return {
    backend: backend,
    uid: meta.uid,
    image: meta.annotations?.['kcli.dev/image'],
  };
}
