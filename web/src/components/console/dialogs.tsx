"use client";

import React, { useState } from "react";
import { type ConsoleSource, type Database, toConsoleError } from "./source";
import { ErrorText, INPUT, LABEL, Modal, PRIMARY, SECONDARY } from "./ui";

function useSubmit(action: () => Promise<void>) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError("");
    try {
      await action();
    } catch (err) {
      setError(toConsoleError(err).message);
      setBusy(false);
    }
  };
  return { busy, error, submit };
}

interface CreateProps {
  source: ConsoleSource;
  onClose: () => void;
  onCreated: (db: Database) => void;
}

export function CreateDialog({ source, onClose, onCreated }: CreateProps) {
  const [name, setName] = useState("");
  const { busy, error, submit } = useSubmit(async () => onCreated(await source.create(name)));

  return (
    <Modal title="New database" onClose={onClose}>
      <form onSubmit={submit} className="space-y-4">
        <div>
          <label htmlFor="new-name" className={LABEL}>
            Name
          </label>
          <input
            id="new-name"
            required
            autoFocus
            maxLength={63}
            pattern="[A-Za-z0-9][A-Za-z0-9._\-]*"
            title="Letters, digits, dots, dashes and underscores, starting with a letter or digit"
            placeholder="sessions"
            value={name}
            onChange={(e) => setName(e.target.value)}
            className={INPUT}
          />
        </div>
        {error && <ErrorText>{error}</ErrorText>}
        <div className="pt-3 border-t border-[#414042] flex items-center justify-end gap-2.5">
          <button type="button" onClick={onClose} className={SECONDARY}>
            Cancel
          </button>
          <button type="submit" disabled={busy} className={PRIMARY}>
            {busy ? "Creating" : "Create"}
          </button>
        </div>
      </form>
    </Modal>
  );
}

interface DeleteProps {
  source: ConsoleSource;
  db: Database;
  onClose: () => void;
  onDeleted: () => void;
}

export function DeleteDialog({ source, db, onClose, onDeleted }: DeleteProps) {
  const [typed, setTyped] = useState("");
  const { busy, error, submit } = useSubmit(async () => {
    await source.remove(db.id);
    onDeleted();
  });

  return (
    <Modal title={`Delete ${db.name}`} onClose={onClose}>
      <form onSubmit={submit} className="space-y-4">
        <p className="text-[13px] text-[#d1d3d4] leading-relaxed">
          This stops the database and deletes its data. It cannot be undone.
        </p>
        <div>
          <label htmlFor="confirm-name" className="block text-[12px] text-[#a7a9ac] mb-1">
            Type {db.name} to confirm
          </label>
          <input
            id="confirm-name"
            autoFocus
            autoComplete="off"
            value={typed}
            onChange={(e) => setTyped(e.target.value)}
            className={INPUT}
          />
        </div>
        {error && <ErrorText>{error}</ErrorText>}
        <div className="pt-3 border-t border-[#414042] flex items-center justify-end gap-2.5">
          <button type="button" onClick={onClose} className={SECONDARY}>
            Cancel
          </button>
          <button
            type="submit"
            disabled={busy || typed !== db.name}
            className={`${PRIMARY} bg-[#c53030] hover:bg-[#a52727]`}
          >
            {busy ? "Deleting" : "Delete"}
          </button>
        </div>
      </form>
    </Modal>
  );
}
