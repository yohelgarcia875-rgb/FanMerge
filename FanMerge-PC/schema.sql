CREATE TABLE `fm_books` (
	`id` text PRIMARY KEY NOT NULL,
	`user_id` text NOT NULL,
	`title` text NOT NULL,
	`author` text DEFAULT '' NOT NULL,
	`language` text DEFAULT 'und' NOT NULL,
	`source_url` text DEFAULT '' NOT NULL,
	`source_host` text DEFAULT 'archivo local' NOT NULL,
	`status` text DEFAULT 'paused' NOT NULL,
	`expected_count` integer,
	`connector_id` text DEFAULT 'generic' NOT NULL,
	`connector_version` integer DEFAULT 1 NOT NULL,
	`selectors_json` text DEFAULT '{}' NOT NULL,
	`created_at` text NOT NULL,
	`updated_at` text NOT NULL,
	`last_error` text,
	`next_run_at` integer DEFAULT 0 NOT NULL,
	`discovery_mode` text DEFAULT 'manual' NOT NULL,
	`lease_token` text,
	`lease_until` integer DEFAULT 0 NOT NULL
);
--> statement-breakpoint
CREATE INDEX `fm_books_user` ON `fm_books` (`user_id`,`updated_at`);--> statement-breakpoint
CREATE TABLE `fm_chapters` (
	`id` text PRIMARY KEY NOT NULL,
	`book_id` text NOT NULL,
	`position` real NOT NULL,
	`title` text NOT NULL,
	`url` text NOT NULL,
	`status` text DEFAULT 'pending' NOT NULL,
	`char_count` integer DEFAULT 0 NOT NULL,
	`hash` text,
	`error` text,
	`attempts` integer DEFAULT 0 NOT NULL,
	`html` text DEFAULT '' NOT NULL,
	`text` text DEFAULT '' NOT NULL,
	`updated_at` text NOT NULL,
	FOREIGN KEY (`book_id`) REFERENCES `fm_books`(`id`) ON UPDATE no action ON DELETE cascade
);
--> statement-breakpoint
CREATE UNIQUE INDEX `fm_chapters_source` ON `fm_chapters` (`book_id`,`url`);--> statement-breakpoint
CREATE INDEX `fm_chapters_order` ON `fm_chapters` (`book_id`,`position`,`id`);--> statement-breakpoint
CREATE INDEX `fm_chapters_status` ON `fm_chapters` (`book_id`,`status`);--> statement-breakpoint
CREATE TABLE `fm_connector_versions` (
	`id` text PRIMARY KEY NOT NULL,
	`user_id` text NOT NULL,
	`host` text NOT NULL,
	`version` integer NOT NULL,
	`selectors_json` text NOT NULL,
	`created_at` text NOT NULL
);
--> statement-breakpoint
CREATE UNIQUE INDEX `fm_connector_unique` ON `fm_connector_versions` (`user_id`,`host`,`version`);--> statement-breakpoint
CREATE TABLE `fm_events` (
	`id` text PRIMARY KEY NOT NULL,
	`book_id` text NOT NULL,
	`kind` text NOT NULL,
	`message` text NOT NULL,
	`created_at` text NOT NULL,
	FOREIGN KEY (`book_id`) REFERENCES `fm_books`(`id`) ON UPDATE no action ON DELETE cascade
);
--> statement-breakpoint
CREATE INDEX `fm_events_book` ON `fm_events` (`book_id`,`created_at`);--> statement-breakpoint
CREATE TABLE `fm_host_schedule` (
	`host` text PRIMARY KEY NOT NULL,
	`next_allowed_at` integer DEFAULT 0 NOT NULL
);
--> statement-breakpoint
CREATE TABLE `fm_import_batches` (
	`id` text PRIMARY KEY NOT NULL,
	`user_id` text NOT NULL,
	`book_id` text NOT NULL,
	`created_at` text NOT NULL,
	FOREIGN KEY (`book_id`) REFERENCES `fm_books`(`id`) ON UPDATE no action ON DELETE cascade
);
