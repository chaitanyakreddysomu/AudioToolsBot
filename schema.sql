-- Run this once in the Supabase SQL editor.

-- One row per user, created/touched on every /start.
create table if not exists users (
  telegram_id bigint primary key,
  username text,
  full_name text,
  joined_at timestamptz not null default now()
);

-- The old combined settings table, specialized to just Audio Tools - renamed
-- the first time this runs; on later re-runs bot_users no longer exists, so
-- this creates audio_tools fresh instead of erroring out.
alter table if exists bot_users rename to audio_tools;
create table if not exists audio_tools (
  telegram_id bigint primary key,
  artist text,
  caption text,
  updated_at timestamptz not null default now()
);

-- Tracks whether the artist tag was ever set/removed, for the Set Artist
-- button color (unset = default/blue, set = green); Remove Artist is
-- always red regardless of this.
alter table audio_tools add column if not exists artist_status text not null default 'unset';
update audio_tools set artist_status = 'set' where artist is not null and artist_status = 'unset';

-- Caption replaces the old title_mode/fixed_title/bulk_prefix/bulk_counter
-- feature set (title_mode etc. are left in place, just unused, so no data
-- is dropped - delete those columns yourself later if you're sure).
alter table audio_tools add column if not exists caption text;
alter table audio_tools add column if not exists caption_status text not null default 'unset';

-- Overall Settings master on/off switches. Artist/caption default on so
-- existing users see no behaviour change; compression defaults off since
-- that feature isn't built yet.
alter table audio_tools add column if not exists artist_enabled boolean not null default true;
alter table audio_tools add column if not exists caption_enabled boolean not null default true;
alter table audio_tools add column if not exists compression_enabled boolean not null default false;
alter table audio_tools add column if not exists remove_cover_enabled boolean not null default false;

-- Backfill users from whoever already has audio_tools rows, so the foreign
-- key below doesn't reject existing data.
insert into users (telegram_id)
select telegram_id from audio_tools
on conflict (telegram_id) do nothing;

do $$
begin
  if not exists (
    select 1 from pg_constraint where conname = 'audio_tools_telegram_id_fkey'
  ) then
    alter table audio_tools
      add constraint audio_tools_telegram_id_fkey
      foreign key (telegram_id) references users(telegram_id) on delete cascade;
  end if;
end $$;

-- Empty placeholder tables for the other tool categories - columns get
-- added once each tool's own functionality is actually built.
create table if not exists cover_tools (
  telegram_id bigint primary key references users(telegram_id) on delete cascade,
  updated_at timestamptz not null default now()
);

-- cover_status: unset (leave whatever cover the file already has alone) |
-- set (apply cover_file_id below) | removed (strip any existing cover).
-- cover_file_id is the Telegram file_id of the photo the user sent - small
-- enough to just re-fetch from Telegram each time it's needed instead of
-- storing the image bytes ourselves.
alter table cover_tools add column if not exists cover_status text not null default 'unset';
alter table cover_tools add column if not exists cover_file_id text;

create table if not exists branding_tools (
  telegram_id bigint primary key references users(telegram_id) on delete cascade,
  updated_at timestamptz not null default now()
);

create table if not exists audio_enhancer (
  telegram_id bigint primary key references users(telegram_id) on delete cascade,
  updated_at timestamptz not null default now()
);

create table if not exists batch_tools (
  telegram_id bigint primary key references users(telegram_id) on delete cascade,
  updated_at timestamptz not null default now()
);
