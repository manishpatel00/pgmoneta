/*
 * Copyright (C) 2026 The pgmoneta community
 *
 * Redistribution and use in source and binary forms, with or without modification,
 * are permitted provided that the following conditions are met:
 *
 * 1. Redistributions of source code must retain the above copyright notice, this list
 * of conditions and the following disclaimer.
 *
 * 2. Redistributions in binary form must reproduce the above copyright notice, this
 * list of conditions and the following disclaimer in the documentation and/or other
 * materials provided with the distribution.
 *
 * 3. Neither the name of the copyright holder nor the names of its contributors may
 * be used to endorse or promote products derived from this software without specific
 * prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY
 * EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES
 * OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL
 * THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 * SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT
 * OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR
 * TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
#include <pgmoneta.h>
#include <aes.h>
#include <compression.h>
#include <info.h>
#include <logging.h>
#include <manifest.h>
#include <migration.h>
#include <utils.h>
#include <walfile.h>

#include <errno.h>
#include <fts.h>
#include <sys/wait.h>
#include <unistd.h>

static int
fetch(char* repository, char* command, char* first, char* second)
{
   int status;
   pid_t child = fork();
   if (child == 0)
   {
      /* wal-fetch otherwise starts a prefetch process that can outlive staging. */
      if (setenv("WALG_FILE_PREFIX", repository, 1) == 0 &&
          (strcmp(command, "wal-fetch") || setenv("WALG_DOWNLOAD_CONCURRENCY", "1", 1) == 0))
      {
         execlp("wal-g", "wal-g", command, first, second, "--target-storage", "default", (char*)NULL);
      }
      _exit(127);
   }
   if (child < 0)
   {
      return 1;
   }
   while (waitpid(child, &status, 0) < 0)
   {
      if (errno != EINTR)
      {
         return 1;
      }
   }
   return !(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

static char*
string_field(struct json* json, char* key)
{
   enum value_type type;
   uintptr_t value = pgmoneta_json_get_typed(json, key, &type);
   return type == ValueString ? (char*)value : NULL;
}

static uint64_t
number_field(struct json* json, char* key)
{
   enum value_type type;
   uintptr_t value = pgmoneta_json_get_typed(json, key, &type);
   return type == ValueInt64 ? value : 0;
}

static bool
wal_name(char* name)
{
   return name && strlen(name) == 24 && strspn(name, "0123456789ABCDEF") == 24;
}

static int
fetch_wal(char* repo, char* data, struct json* sentinel, struct backup* backup)
{
   char* first = string_field(sentinel, "StartWalFileName");
   char* last = string_field(sentinel, "EndWalFileName");
   uint64_t start = number_field(sentinel, "LSN");
   uint64_t end = number_field(sentinel, "FinishLSN");
   uint64_t system_id = number_field(sentinel, "SystemIdentifier");
   struct xlog_long_page_header_data header;
   uint32_t size = 0;
   char name[25];
   char path[MAX_PATH];
   struct stat st;

   if (!wal_name(first) || !wal_name(last) || !start || end <= start || !system_id ||
       strncmp(first, last, 8) || strcmp(first, last) > 0)
   {
      return 1;
   }
   if (snprintf(path, sizeof(path), "%s/pg_wal", data) >= (int)sizeof(path) ||
       lstat(path, &st) || !S_ISDIR(st.st_mode))
   {
      return 1;
   }
   strcpy(name, first);
   strcpy(backup->wal, first);
   sscanf(first, "%8X", &backup->start_timeline);
   backup->end_timeline = backup->start_timeline;
   backup->start_lsn_hi32 = start >> 32;
   backup->start_lsn_lo32 = (uint32_t)start;
   backup->end_lsn_hi32 = end >> 32;
   backup->end_lsn_lo32 = (uint32_t)end;
   for (;;)
   {
      FILE* file;
      if (snprintf(path, sizeof(path), "%s/pg_wal/%s", data, name) >= (int)sizeof(path) ||
          lstat(path, &st) == 0 || errno != ENOENT || fetch(repo, "wal-fetch", name, path) || stat(path, &st) || !(file = fopen(path, "rb")))
      {
         return 1;
      }
      bool ok = fread(&header, sizeof(header), 1, file) == 1;
      fclose(file);
      if (!ok || header.xlp_sysid != system_id || header.xlp_seg_size != st.st_size ||
          header.xlp_seg_size < (1U << 20) || header.xlp_seg_size > (1U << 30) ||
          (header.xlp_seg_size & (header.xlp_seg_size - 1)) ||
          (size && size != header.xlp_seg_size))
      {
         return 1;
      }
      size = header.xlp_seg_size;
      uint64_t address = header.std.xlp_pageaddr;
      char expected[25];
      snprintf(expected, sizeof(expected), "%08X%08X%08X", backup->start_timeline,
               (uint32_t)(address >> 32), (uint32_t)address / size);
      if (strcmp(expected, name) || address % size ||
          (!strcmp(first, name) && address / size != (start - 1) / size))
      {
         return 1;
      }
      if (address / size == (end - 1) / size)
      {
         return strcmp(name, last) != 0;
      }
      if (strcmp(name, last) >= 0 || address / size > (end - 1) / size)
      {
         return 1;
      }
      address += size;
      snprintf(name, sizeof(name), "%08X%08X%08X", backup->start_timeline,
               (uint32_t)(address >> 32), (uint32_t)address / size);
   }
}

static int
write_manifests(char* data, char* directory, struct backup* backup, uint64_t system_id)
{
   struct csv_writer* writer = NULL;
   struct json* manifest = NULL;
   struct json* files = NULL;
   struct json* ranges = NULL;
   struct json* range = NULL;
   char* pg_manifest = pgmoneta_format_and_append(NULL, "%s/backup_manifest", data);
   char* csv = pgmoneta_format_and_append(NULL, "%s/backup.manifest", directory);
   char* paths[] = {data, NULL};
   FTS* tree = NULL;
   FTSENT* item;
   char start[20], end[20];
   int result = 1;

   if (!pg_manifest || !csv || pgmoneta_json_create(&manifest) || pgmoneta_json_create(&files) ||
       pgmoneta_json_create(&ranges) || pgmoneta_json_create(&range) ||
       pgmoneta_csv_writer_init(csv, &writer) || !(tree = fts_open(paths, FTS_PHYSICAL | FTS_NOCHDIR, NULL)))
   {
      goto done;
   }
   while ((errno = 0, item = fts_read(tree)) != NULL)
   {
      if (item->fts_level && (strpbrk(item->fts_name, ",\"\\") || strcspn(item->fts_name, "\r\n") < strlen(item->fts_name)))
      {
         pgmoneta_log_error("Cannot represent file name in backup manifest: %s", item->fts_name);
         goto done;
      }
      if (item->fts_info == FTS_D || item->fts_info == FTS_DP)
      {
         continue;
      }
      if (item->fts_info != FTS_F)
      {
         goto done;
      }
      char* relative = item->fts_path + strlen(data) + 1;
      uint64_t size = item->fts_statp->st_size;
      backup->restore_size += size;
      backup->biggest_file_size = MAX(backup->biggest_file_size, size);
      if (pgmoneta_starts_with(relative, "pg_wal/") || !strcmp(relative, "backup_manifest"))
      {
         continue;
      }
      struct json* file = NULL;
      if (pgmoneta_get_file_manifest(item->fts_path, relative, item->fts_statp->st_mtime, &file))
      {
         goto done;
      }
      char* columns[] = {relative, (char*)pgmoneta_json_get(file, MANIFEST_FILE_KEY_CHECKSUM)};
      if (pgmoneta_csv_write(writer, MANIFEST_COLUMN_COUNT, columns) || pgmoneta_json_append(files, (uintptr_t)file, ValueJSON))
      {
         pgmoneta_json_destroy(file);
         goto done;
      }
   }
   if (errno || pgmoneta_manifest_write_directory_entries(writer, data, ""))
   {
      goto done;
   }
   snprintf(start, sizeof(start), "%X/%X", backup->start_lsn_hi32, backup->start_lsn_lo32);
   snprintf(end, sizeof(end), "%X/%X", backup->end_lsn_hi32, backup->end_lsn_lo32);
   pgmoneta_json_put(range, "Timeline", backup->start_timeline, ValueInt32);
   pgmoneta_json_put(range, "Start-LSN", (uintptr_t)start, ValueString);
   pgmoneta_json_put(range, "End-LSN", (uintptr_t)end, ValueString);
   pgmoneta_json_append(ranges, (uintptr_t)range, ValueJSON);
   range = NULL;
   pgmoneta_json_put(manifest, MANIFEST_KEY_WAL_RANGES, (uintptr_t)ranges, ValueJSON);
   ranges = NULL;
   pgmoneta_json_put(manifest, MANIFEST_KEY_FILES, (uintptr_t)files, ValueJSON);
   files = NULL;
   int version = backup->major_version >= 17 ? 2 : 1;
   pgmoneta_json_put(manifest, MANIFEST_KEY_VERSION, version, ValueInt32);
   if (version == 2)
   {
      pgmoneta_json_put(manifest, MANIFEST_KEY_SYS_IDENTIFIER, system_id, ValueUInt64);
   }
   result = pgmoneta_write_postgresql_manifest(manifest, pg_manifest);
done:
   if (tree)
   {
      fts_close(tree);
   }
   if (writer && pgmoneta_csv_writer_destroy(writer))
   {
      result = 1;
   }
   pgmoneta_json_destroy(manifest);
   pgmoneta_json_destroy(files);
   pgmoneta_json_destroy(ranges);
   pgmoneta_json_destroy(range);
   free(pg_manifest);
   free(csv);
   return result;
}

int
pgmoneta_migrate_walg(char* backup_id, char* server)
{
   struct main_configuration* config = (struct main_configuration*)shmem;
   char* repo = config->muse.source_data_dir;
   char* sentinel_path = NULL;
   char* root = NULL;
   char* stage = NULL;
   char* stage_root = NULL;
   char* directory = NULL;
   char* data = NULL;
   char* target = NULL;
   char* checkpoint = NULL;
   char* start = NULL;
   uint64_t start_lsn;
   uint64_t checkpoint_lsn;
   struct json* sentinel = NULL;
   struct backup* backup = calloc(1, sizeof(struct backup));
   struct tm timestamp = {0};
   bool staged = false;
   int result = 1;

   if (!backup || !pgmoneta_starts_with(backup_id, "base_") || !wal_name(backup_id + 5) ||
       !*server || strchr(server, '/') || !strcmp(server, ".") || !strcmp(server, "..") || !*config->base_dir)
   {
      pgmoneta_log_error("Specify a named full WAL-G backup, target server and base directory");
      goto done;
   }
   sentinel_path = pgmoneta_format_and_append(NULL, "%s/basebackups_005/%s_backup_stop_sentinel.json", repo, backup_id);
   if (!sentinel_path || pgmoneta_json_read_file(sentinel_path, &sentinel) || pgmoneta_json_contains_key(sentinel, "DeltaFrom") ||
       pgmoneta_json_contains_key(sentinel, "Spec") || pgmoneta_json_contains_key(sentinel, "spec"))
   {
      pgmoneta_log_error("Expected a local full WAL-G backup without tablespaces: %s", sentinel_path);
      goto done;
   }
   char* time = string_field(sentinel, "StartTime");
   int version = number_field(sentinel, "PgVersion");
   if (version < 150000 || !time || !strptime(time, "%Y-%m-%dT%H:%M:%S", &timestamp) ||
       !strftime(backup->label, sizeof(backup->label), "%Y%m%d%H%M%S", &timestamp))
   {
      pgmoneta_log_error("Missing or unsupported WAL-G backup metadata");
      goto done;
   }
   backup->major_version = version / 10000;
   backup->minor_version = version % 10000;
   backup->type = TYPE_FULL;
   backup->valid = VALID_TRUE;
   backup->encryption = config->common.encryption;
   backup->compression = config->compression_type;

   root = pgmoneta_format_and_append(NULL, "%s/%s/backup", config->base_dir, server);
   if (!root)
   {
      goto done;
   }
   target = pgmoneta_format_and_append(NULL, "%s/%s", root, backup->label);
   stage = pgmoneta_format_and_append(NULL, "%s/%s/.muse-XXXXXX", config->base_dir, server);
   if (!target || !stage || pgmoneta_mkdir(root) || pgmoneta_exists(target) || !mkdtemp(stage))
   {
      pgmoneta_log_error("Cannot stage new backup for %s", target);
      goto done;
   }
   staged = true;
   stage_root = pgmoneta_format_and_append(NULL, "%s/", stage);
   directory = pgmoneta_format_and_append(NULL, "%s/%s", stage, backup->label);
   data = pgmoneta_format_and_append(NULL, "%s/%s/data", stage, backup->label);
   if (!stage_root || !directory || !data || pgmoneta_mkdir(data) || fetch(repo, "backup-fetch", data, backup_id) ||
       pgmoneta_read_start_wal_location(data, &start) || pgmoneta_string_to_lsn(start, &start_lsn) ||
       start_lsn != number_field(sentinel, "LSN") || pgmoneta_read_checkpoint_info(data, &checkpoint) ||
       pgmoneta_string_to_lsn(checkpoint, &checkpoint_lsn) || fetch_wal(repo, data, sentinel, backup) ||
       write_manifests(data, directory, backup, number_field(sentinel, "SystemIdentifier")))
   {
      pgmoneta_log_error("Failed to import data, recovery WAL or manifests for %s", backup_id);
      goto done;
   }
   if ((backup->compression != COMPRESSION_NONE && pgmoneta_compress_directory(-1, data, backup->compression, NULL, NULL)) ||
       (backup->encryption != ENCRYPTION_NONE && pgmoneta_encrypt_directory(-1, data, NULL, NULL)))
   {
      goto done;
   }
   backup->checkpoint_lsn_hi32 = checkpoint_lsn >> 32;
   backup->checkpoint_lsn_lo32 = (uint32_t)checkpoint_lsn;
   backup->backup_size = pgmoneta_directory_size(directory);
   if (pgmoneta_save_info(stage_root, backup) || rename(directory, target))
   {
      pgmoneta_log_error("Failed to publish backup %s", target);
      goto done;
   }
   result = 0;
done:
   if (staged)
   {
      pgmoneta_delete_directory(stage);
   }
   pgmoneta_json_destroy(sentinel);
   free(backup);
   free(checkpoint);
   free(start);
   free(target);
   free(data);
   free(directory);
   free(stage_root);
   free(stage);
   free(root);
   free(sentinel_path);
   return result;
}
