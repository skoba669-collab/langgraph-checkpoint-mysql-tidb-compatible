/*
 Navicat Premium Data Transfer

 Source Server         : tidb8
 Source Server Type    : MySQL
 Source Server Version : 80011 (8.0.11-TiDB-v8.5.0)
 Source Host           : localhost:4000
 Source Schema         : agent_checkpoints

 Target Server Type    : MySQL
 Target Server Version : 80011 (8.0.11-TiDB-v8.5.0)
 File Encoding         : 65001

 Date: 23/10/2025 16:33:52
*/

SET NAMES utf8mb4;
SET FOREIGN_KEY_CHECKS = 0;

-- ----------------------------
-- Table structure for checkpoint_blobs
-- ----------------------------
DROP TABLE IF EXISTS `checkpoint_blobs`;
CREATE TABLE `checkpoint_blobs`  (
  `thread_id` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  `checkpoint_ns` varchar(2000) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT '',
  `channel` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  `version` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  `type` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  `blob` longblob NULL,
  `checkpoint_ns_hash` binary(16) NOT NULL,
  PRIMARY KEY (`thread_id`, `checkpoint_ns_hash`, `channel`, `version`) USING BTREE,
  INDEX `checkpoint_blobs_thread_id_idx`(`thread_id` ASC) USING BTREE
) ENGINE = InnoDB CHARACTER SET = utf8mb4 COLLATE = utf8mb4_general_ci ROW_FORMAT = Compact;

-- ----------------------------
-- Table structure for checkpoint_migrations
-- ----------------------------
DROP TABLE IF EXISTS `checkpoint_migrations`;
CREATE TABLE `checkpoint_migrations`  (
  `v` int NOT NULL,
  PRIMARY KEY (`v`) USING BTREE
) ENGINE = InnoDB CHARACTER SET = utf8mb4 COLLATE = utf8mb4_general_ci ROW_FORMAT = Compact;

-- ----------------------------
-- Table structure for checkpoint_writes
-- ----------------------------
DROP TABLE IF EXISTS `checkpoint_writes`;
CREATE TABLE `checkpoint_writes`  (
  `thread_id` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  `checkpoint_ns` varchar(2000) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT '',
  `checkpoint_id` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  `task_id` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  `idx` int NOT NULL,
  `channel` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  `type` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL DEFAULT NULL,
  `blob` longblob NOT NULL,
  `checkpoint_ns_hash` binary(16) NOT NULL,
  `task_path` varchar(2000) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT '',
  PRIMARY KEY (`thread_id`, `checkpoint_ns_hash`, `checkpoint_id`, `task_id`, `idx`) USING BTREE,
  INDEX `checkpoint_writes_thread_id_idx`(`thread_id` ASC) USING BTREE
) ENGINE = InnoDB CHARACTER SET = utf8mb4 COLLATE = utf8mb4_general_ci ROW_FORMAT = Compact;

-- ----------------------------
-- Table structure for checkpoints
-- ----------------------------
DROP TABLE IF EXISTS `checkpoints`;
CREATE TABLE `checkpoints`  (
  `thread_id` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  `checkpoint_ns` varchar(2000) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT '',
  `checkpoint_id` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  `parent_checkpoint_id` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL DEFAULT NULL,
  `type` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL DEFAULT NULL,
  `checkpoint` json NOT NULL,
  `metadata` json NOT NULL,
  `checkpoint_ns_hash` binary(16) NOT NULL,
  PRIMARY KEY (`thread_id`, `checkpoint_ns_hash`, `checkpoint_id`) USING BTREE,
  INDEX `checkpoints_thread_id_idx`(`thread_id` ASC) USING BTREE,
  INDEX `checkpoints_checkpoint_id_idx`(`checkpoint_id` ASC) USING BTREE
) ENGINE = InnoDB CHARACTER SET = utf8mb4 COLLATE = utf8mb4_general_ci ROW_FORMAT = Compact;

SET FOREIGN_KEY_CHECKS = 1;
