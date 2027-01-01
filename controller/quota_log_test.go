package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQuotaLogsDatabaseMatrix(t *testing.T) {
	for _, kind := range []string{"sqlite", "mysql", "postgres", "clickhouse"} {
		t.Run(kind, func(t *testing.T) {
			dsn := os.Getenv("TEST_" + strings.ToUpper(kind) + "_DSN")
			if kind != "sqlite" && dsn == "" {
				t.Skip("TEST_" + strings.ToUpper(kind) + "_DSN is not configured")
			}
			require.NoError(t, i18n.Init())
			previousDB, previousLogDB := model.DB, model.LOG_DB
			previousMain, previousLog := common.MainDatabaseType(), common.LogDatabaseType()
			previousRedis, previousMaster, previousConsume, previousPath := common.RedisEnabled, common.IsMasterNode, common.LogConsumeEnabled, common.SQLitePath
			t.Cleanup(func() {
				model.DB, model.LOG_DB = previousDB, previousLogDB
				common.SetDatabaseTypes(previousMain, previousLog)
				common.RedisEnabled, common.IsMasterNode, common.LogConsumeEnabled, common.SQLitePath = previousRedis, previousMaster, previousConsume, previousPath
			})
			mainKind, mainDSN := kind, dsn
			if kind == "clickhouse" {
				mainKind, mainDSN = "sqlite", ""
			}
			mainDB, _ := newAuditTestDatabase(t, mainKind, mainDSN)
			_, logDSN := newAuditTestDatabase(t, kind, dsn)
			model.DB = mainDB
			common.SetMainDatabaseType(common.DatabaseType(mainKind))
			common.RedisEnabled, common.IsMasterNode, common.LogConsumeEnabled = false, true, true
			logSetting := operation_setting.GetLogSetting()
			previousExport := logSetting.UserExportEnabled
			logSetting.UserExportEnabled = true
			t.Cleanup(func() { logSetting.UserExportEnabled = previousExport })
			require.NoError(t, mainDB.AutoMigrate(&model.User{}, &model.UserAccessToken{}, &model.Checkin{}, &model.Log{}))
			if kind == "sqlite" {
				common.SQLitePath, logDSN = logDSN, "local"
			}
			t.Setenv("LOG_SQL_DSN", logDSN)
			require.NoError(t, model.InitLogDB())
			connection, err := model.LOG_DB.DB()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, connection.Close()) })
			versionSQL := "SELECT version()"
			if kind == "sqlite" {
				versionSQL = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, model.LOG_DB.Raw(versionSQL).Scan(&version).Error)
			t.Logf("main database: %s; independent log database: %s %s", mainKind, kind, version)

			admin := model.User{Username: "quota-admin", Role: common.RoleAdminUser, Status: common.UserStatusEnabled, AuthVersion: 1, AffCode: "quota-admin"}
			user := model.User{Username: "quota-owner", Group: "business", Role: common.RoleCommonUser, Status: common.UserStatusEnabled, AuthVersion: 1, AffCode: "quota-owner", Quota: 1000}
			require.NoError(t, mainDB.Create(&admin).Error)
			require.NoError(t, mainDB.Create(&user).Error)
			scopes, err := service.NormalizeAccessTokenScopes(admin.Id, admin.Role, []string{"log:write", "log:read"})
			require.NoError(t, err)
			adminPAT, _ := createScopedAccessToken(t, admin.Id, time.Now().Unix()+3600, scopes...)
			userPAT, _ := createScopedAccessToken(t, user.Id, time.Now().Unix()+3600, "wallet:write", "usage:read")
			readOnlyPAT, _ := createScopedAccessToken(t, admin.Id, time.Now().Unix()+3600, "log:read")
			expiredPAT, _ := createScopedAccessToken(t, admin.Id, time.Now().Unix()-1, "log:write")
			_, err = service.NormalizeAccessTokenScopes(user.Id, user.Role, []string{"log:write"})
			require.ErrorIs(t, err, service.ErrAccessTokenScopeForbidden)
			// Preserve an existing business row across repeated startup. Its token
			// counts also prove that all quota-consuming types enter statistics.
			require.NoError(t, model.LOG_DB.Create(&model.Log{UserId: user.Id, Username: user.Username, Group: user.Group, Type: 8, Quota: 100, PromptTokens: 7, CompletionTokens: 3, CreatedAt: time.Now().Unix(), RequestId: "retained-meeting"}).Error)
			require.NoError(t, model.InitLogDB())
			secondConnection, err := model.LOG_DB.DB()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, secondConnection.Close()) })
			var retained model.Log
			require.NoError(t, model.LOG_DB.Where("request_id = ?", "retained-meeting").Take(&retained).Error)
			assert.Equal(t, 100, retained.Quota)
			assert.Empty(t, retained.Source, "direct legacy insert without source remains empty in storage")
			retainedBySource, retainedTotal, err := model.GetUserLogs(user.Id, model.LogFilter{Source: operation_setting.LogSourceThirdParty, Group: user.Group}, 0, 20)
			require.NoError(t, err)
			assert.EqualValues(t, 1, retainedTotal)
			require.Len(t, retainedBySource, 1)
			assert.Equal(t, operation_setting.LogSourceThirdParty, retainedBySource[0].Source)

			router := gin.New()
			router.Use(middleware.RequestId())
			router.POST("/api/log/quota", middleware.AdminAuth(), RecordLogWithQuota)
			router.POST("/api/user/checkin", middleware.UserAuth(), DoCheckin)
			router.GET("/api/log/stat", middleware.AdminAuth(), GetLogsStat)
			router.GET("/api/log/self/export", middleware.UserAuth(), ExportUserLogs)
			for i := range 13 {
				logType := i + 1
				other := `{"public":"visible","large_id":9007199254740993,"admin_info":{"operator":"admin-only"},"root_info":{"diagnostic":"root-only"},"audit_info":{"trace":"audit-only"},"channel_id":99,"reject_reason":"legacy-reason"}`
				response := performQuotaLogRequest(t, router, http.MethodPost, "/api/log/quota", map[string]any{"user_id": user.Id, "log_type": logType, "quota": 10, "content": "  业务额度  ", "other": other}, adminPAT)
				require.Contains(t, response.Body.String(), `"success":true`)
				var log model.Log
				require.NoError(t, model.LOG_DB.Where("request_id = ?", response.Header().Get(common.RequestIdKey)).Take(&log).Error)
				assert.Equal(t, logType, log.Type)
				assert.Equal(t, 10, log.Quota)
				assert.Equal(t, "业务额度", log.Content)
				assert.Equal(t, user.Group, log.Group)
				assert.Equal(t, user.Username, log.Username)
				assert.Contains(t, log.Other, "9007199254740993")
				assert.Contains(t, log.Other, "root-only")
				model.FormatAdminLogs([]*model.Log{&log})
				assert.Contains(t, log.Other, "admin-only")
				assert.NotContains(t, log.Other, "root-only")
			}
			logs, total, err := model.GetUserLogs(user.Id, model.LogFilter{Type: 13, Group: user.Group}, 0, 20)
			require.NoError(t, err)
			assert.EqualValues(t, 1, total)
			require.Len(t, logs, 1)
			assert.Equal(t, operation_setting.LogSourceThirdParty, logs[0].Source)
			assert.JSONEq(t, `{"public":"visible","large_id":9007199254740993}`, logs[0].Other)
			activityLogs, activityTotal, err := model.GetUserLogs(user.Id, model.LogFilter{Type: 9, Group: user.Group}, 0, 20)
			require.NoError(t, err)
			assert.EqualValues(t, 1, activityTotal)
			require.Len(t, activityLogs, 1)
			assert.Empty(t, activityLogs[0].Source)
			assert.JSONEq(t, `{"public":"visible","large_id":9007199254740993}`, activityLogs[0].Other)
			export := performQuotaLogRequest(t, router, http.MethodGet, "/api/log/self/export?type=13&group=business&source=third_party", nil, userPAT)
			require.Equal(t, http.StatusOK, export.Code)
			assert.Contains(t, export.Header().Get("Content-Type"), "application/x-ndjson")
			lines := strings.Split(strings.TrimSpace(export.Body.String()), "\n")
			require.Len(t, lines, 2, export.Body.String())
			var exported model.Log
			require.NoError(t, common.UnmarshalJsonStr(lines[0], &exported))
			assert.Equal(t, 13, exported.Type)
			assert.Equal(t, 10, exported.Quota)
			assert.Equal(t, "业务额度", exported.Content)
			assert.Equal(t, operation_setting.LogSourceThirdParty, exported.Source)
			assert.JSONEq(t, logs[0].Other, exported.Other)
			assert.Contains(t, lines[1], `"success":true`)
			assert.Contains(t, lines[1], `"count":1`)
			stat := performQuotaLogRequest(t, router, http.MethodGet, "/api/log/stat?username=quota-owner&group=business", nil, adminPAT)
			var stats struct {
				Success bool       `json:"success"`
				Data    model.Stat `json:"data"`
			}
			require.NoError(t, common.Unmarshal(stat.Body.Bytes(), &stats))
			require.True(t, stats.Success)
			assert.Equal(t, 140, stats.Data.Quota)
			assert.Equal(t, 5, stats.Data.Rpm)
			assert.Equal(t, 10, stats.Data.Tpm)
			assert.Equal(t, 10, model.SumUsedToken(0, 0, 0, "", user.Username, ""))

			zhanResp := performQuotaLogRequest(t, router, http.MethodPost, "/api/log/quota", map[string]any{"user_id": user.Id, "log_type": model.LogTypeConsume, "quota": 25, "content": "zhan_ai usage", "source": operation_setting.LogSourceZhanAI}, adminPAT)
			require.Contains(t, zhanResp.Body.String(), `"success":true`)
			zhanLogs, zhanTotal, err := model.GetUserLogs(user.Id, model.LogFilter{Source: operation_setting.LogSourceZhanAI, Group: user.Group}, 0, 20)
			require.NoError(t, err)
			assert.EqualValues(t, 1, zhanTotal)
			require.Len(t, zhanLogs, 1)
			assert.Equal(t, operation_setting.LogSourceZhanAI, zhanLogs[0].Source)
			assert.Equal(t, 25, zhanLogs[0].Quota)
			zhanStatResp := performQuotaLogRequest(t, router, http.MethodGet, "/api/log/stat?username=quota-owner&group=business&source=zhan_ai", nil, adminPAT)
			var zhanStats struct {
				Success bool       `json:"success"`
				Data    model.Stat `json:"data"`
			}
			require.NoError(t, common.Unmarshal(zhanStatResp.Body.Bytes(), &zhanStats))
			require.True(t, zhanStats.Success)
			assert.Equal(t, 25, zhanStats.Data.Quota)
			assert.Equal(t, 1, zhanStats.Data.Rpm)
			require.NoError(t, mainDB.First(&user, user.Id).Error)
			assert.Equal(t, 1000, user.Quota, "writing business logs must not move the wallet")
			var mainLogCount, operationAudits int64
			require.NoError(t, mainDB.Model(&model.Log{}).Count(&mainLogCount).Error)
			assert.Zero(t, mainLogCount)
			require.NoError(t, model.LOG_DB.Model(&model.AuditLog{}).Where("category = ?", model.AuditCategoryOperation).Count(&operationAudits).Error)
			assert.EqualValues(t, 14, operationAudits)

			for _, tc := range []struct {
				name    string
				changes map[string]any
			}{
				{"missing user", map[string]any{"user_id": 0}},
				{"unknown user", map[string]any{"user_id": 999999}},
				{"unknown type", map[string]any{"log_type": 0}},
				{"unsupported type", map[string]any{"log_type": 14}},
				{"empty content", map[string]any{"content": " \n "}},
				{"negative consumption", map[string]any{"quota": -1}},
				{"oversized quota", map[string]any{"quota": common.MaxWalletQuota + 1}},
				{"malformed metadata", map[string]any{"other": "{"}},
				{"array metadata", map[string]any{"other": "[]"}},
				{"null metadata", map[string]any{"other": "null"}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					body := map[string]any{"user_id": user.Id, "log_type": 13, "quota": 10, "content": "invalid"}
					for key, value := range tc.changes {
						body[key] = value
					}
					response := performQuotaLogRequest(t, router, http.MethodPost, "/api/log/quota", body, adminPAT)
					assert.Contains(t, response.Body.String(), `"success":false`)
				})
			}
			for _, credential := range []string{"", userPAT, readOnlyPAT, expiredPAT} {
				response := performQuotaLogRequest(t, router, http.MethodPost, "/api/log/quota", map[string]any{"user_id": user.Id, "log_type": 13, "quota": 10, "content": "unauthorized"}, credential)
				assert.Contains(t, []int{http.StatusUnauthorized, http.StatusForbidden}, response.Code)
			}
			common.LogConsumeEnabled = false
			response := performQuotaLogRequest(t, router, http.MethodPost, "/api/log/quota", map[string]any{"user_id": user.Id, "log_type": 2, "quota": 10, "content": "disabled"}, adminPAT)
			assert.Contains(t, response.Body.String(), `"success":false`)
			var logCount int64
			require.NoError(t, model.LOG_DB.Model(&model.Log{}).Count(&logCount).Error)
			assert.EqualValues(t, 15, logCount, "rejected writes must leave the log store unchanged")
			response = performQuotaLogRequest(t, router, http.MethodPost, "/api/log/quota", map[string]any{"user_id": user.Id, "log_type": 1, "quota": -10, "content": "signed adjustment"}, adminPAT)
			require.Contains(t, response.Body.String(), `"success":true`)
			var adjustment model.Log
			require.NoError(t, model.LOG_DB.Where("request_id = ?", response.Header().Get(common.RequestIdKey)).Take(&adjustment).Error)
			assert.Equal(t, -10, adjustment.Quota)

			checkinSetting := operation_setting.GetCheckinSetting()
			previousCheckin := *checkinSetting
			t.Cleanup(func() { *checkinSetting = previousCheckin })
			checkinSetting.Enabled, checkinSetting.MinQuota, checkinSetting.MaxQuota = true, 17, 17
			response = performQuotaLogRequest(t, router, http.MethodPost, "/api/user/checkin", nil, userPAT)
			require.Contains(t, response.Body.String(), `"success":true`)
			var checkinLog model.Log
			require.NoError(t, model.LOG_DB.Where("request_id = ?", response.Header().Get(common.RequestIdKey)).Take(&checkinLog).Error)
			assert.Equal(t, 11, checkinLog.Type)
			assert.Equal(t, 17, checkinLog.Quota)
			var metadata struct {
				ContentParts []*common.Message `json:"content_parts"`
			}
			require.NoError(t, common.UnmarshalJsonStr(checkinLog.Other, &metadata))
			require.Len(t, metadata.ContentParts, 1)
			assert.Equal(t, "Daily check-in, received {{quota}}", metadata.ContentParts[0].Key)
			assert.Equal(t, logger.FormatQuota(17), metadata.ContentParts[0].Params["quota"])
			assert.Equal(t, metadata.ContentParts[0].Error(), checkinLog.Content)
			require.NoError(t, mainDB.First(&user, user.Id).Error)
			assert.Equal(t, 1017, user.Quota, "check-in grants its reward exactly once")

			if kind != "clickhouse" {
				t.Run("upgrade from pre-source logs schema is idempotent", func(t *testing.T) {
					upgradeDB, _ := newAuditTestDatabase(t, kind, dsn)
					require.NoError(t, upgradeDB.AutoMigrate(&legacyLogWithoutSource{}))
					assert.False(t, upgradeDB.Migrator().HasColumn(&model.Log{}, "source"))
					require.NoError(t, upgradeDB.Create(&legacyLogWithoutSource{
						UserId:    user.Id,
						Username:  user.Username,
						Group:     user.Group,
						CreatedAt: time.Now().Unix(),
						Type:      model.LogTypeConsume,
						Quota:     42,
						Content:   "legacy consume",
						RequestId: "legacy-consume",
						Other:     `{"model_price":0.1}`,
					}).Error)
					require.NoError(t, upgradeDB.Create(&legacyLogWithoutSource{
						UserId:    user.Id,
						Username:  user.Username,
						Group:     user.Group,
						CreatedAt: time.Now().Unix(),
						Type:      model.LogTypeTopup,
						Quota:     100,
						Content:   "legacy topup",
						RequestId: "legacy-topup",
					}).Error)

					require.NoError(t, upgradeDB.AutoMigrate(&model.Log{}))
					require.NoError(t, upgradeDB.AutoMigrate(&model.Log{}))
					assert.True(t, upgradeDB.Migrator().HasColumn(&model.Log{}, "source"))
					assert.True(t, upgradeDB.Migrator().HasIndex(&model.Log{}, "idx_logs_source"))

					savedLogDB := model.LOG_DB
					model.LOG_DB = upgradeDB
					t.Cleanup(func() { model.LOG_DB = savedLogDB })

					thirdPartyLogs, thirdPartyTotal, err := model.GetUserLogs(user.Id, model.LogFilter{Source: operation_setting.LogSourceThirdParty}, 0, 20)
					require.NoError(t, err)
					assert.EqualValues(t, 1, thirdPartyTotal)
					require.Len(t, thirdPartyLogs, 1)
					assert.Equal(t, "legacy-consume", thirdPartyLogs[0].RequestId)
					assert.Equal(t, 42, thirdPartyLogs[0].Quota)
					assert.Equal(t, operation_setting.LogSourceThirdParty, thirdPartyLogs[0].Source)
					assert.JSONEq(t, `{"model_price":0.1}`, thirdPartyLogs[0].Other)

					zhanOnly, zhanCount, err := model.GetUserLogs(user.Id, model.LogFilter{Source: operation_setting.LogSourceZhanAI}, 0, 20)
					require.NoError(t, err)
					assert.Zero(t, zhanCount)
					assert.Empty(t, zhanOnly)

					topupLogs, topupTotal, err := model.GetUserLogs(user.Id, model.LogFilter{Type: model.LogTypeTopup}, 0, 20)
					require.NoError(t, err)
					assert.EqualValues(t, 1, topupTotal)
					require.Len(t, topupLogs, 1)
					assert.Equal(t, "legacy-topup", topupLogs[0].RequestId)
					assert.Empty(t, topupLogs[0].Source)
				})
			}
		})
	}
}

type legacyLogWithoutSource struct {
	Id                int   `gorm:"index:idx_created_at_id,priority:2;index:idx_user_id_id,priority:2"`
	UserId            int   `gorm:"index;index:idx_user_id_id,priority:1"`
	CreatedAt         int64 `gorm:"bigint;index:idx_created_at_id,priority:1;index:idx_created_at_type"`
	Type              int   `gorm:"index:idx_created_at_type"`
	Content           string
	Username          string `gorm:"index;index:index_username_model_name,priority:2;default:''"`
	TokenName         string `gorm:"index;default:''"`
	ModelName         string `gorm:"index;index:index_username_model_name,priority:1;default:''"`
	Quota             int    `gorm:"default:0"`
	PromptTokens      int    `gorm:"default:0"`
	CompletionTokens  int    `gorm:"default:0"`
	UseTime           int    `gorm:"default:0"`
	IsStream          bool
	ChannelId         int    `gorm:"index"`
	ChannelName       string `gorm:"->"`
	TokenId           int    `gorm:"default:0;index"`
	Group             string `gorm:"index"`
	Ip                string `gorm:"index;default:''"`
	RequestId         string `gorm:"type:varchar(64);index:idx_logs_request_id;default:''"`
	UpstreamRequestId string `gorm:"type:varchar(128);index:idx_logs_upstream_request_id;default:''"`
	Other             string
}

func (legacyLogWithoutSource) TableName() string { return "logs" }

func performQuotaLogRequest(t *testing.T, router *gin.Engine, method, path string, body any, credential string) *httptest.ResponseRecorder {
	t.Helper()
	data, err := common.Marshal(body)
	require.NoError(t, err)
	request := httptest.NewRequest(method, path, strings.NewReader(string(data)))
	request.Header.Set("Content-Type", "application/json")
	if credential != "" {
		request.Header.Set("Authorization", "Bearer "+credential)
	}
	request.Header.Set("User-Agent", fmt.Sprintf("quota-log-%s-test", method))
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	return recorder
}

func TestLogSourceResolution(t *testing.T) {
	require.NoError(t, i18n.Init())
	previousDB, previousLogDB := model.DB, model.LOG_DB
	previousMain, previousLog := common.MainDatabaseType(), common.LogDatabaseType()
	previousRedis, previousConsume := common.RedisEnabled, common.LogConsumeEnabled
	t.Cleanup(func() {
		model.DB, model.LOG_DB = previousDB, previousLogDB
		common.SetDatabaseTypes(previousMain, previousLog)
		common.RedisEnabled, common.LogConsumeEnabled = previousRedis, previousConsume
	})

	db, _ := newAuditTestDatabase(t, "sqlite", "")
	model.DB, model.LOG_DB = db, db
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	common.RedisEnabled, common.LogConsumeEnabled = false, true
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.Token{}, &model.Log{}, &model.Task{}, &model.Channel{}))

	user := model.User{
		Username:    "source-user",
		Group:       "default",
		Role:        common.RoleCommonUser,
		Status:      common.UserStatusEnabled,
		AuthVersion: 1,
		AffCode:     "source-user",
		Quota:       10000,
	}
	require.NoError(t, db.Create(&user).Error)
	token := model.Token{
		UserId:         user.Id,
		Key:            "sourcetestkey1234567890",
		Status:         common.TokenStatusEnabled,
		Name:           "source-token",
		UnlimitedQuota: true,
		ExpiredTime:    -1,
	}
	require.NoError(t, db.Create(&token).Error)

	t.Run("header recognition and TokenAuth header stripping", func(t *testing.T) {
		router := gin.New()
		router.Use(middleware.RequestId(), middleware.TokenAuth())
		router.POST("/v1/chat/completions", func(c *gin.Context) {
			assert.Empty(t, c.Request.Header.Get(operation_setting.LogSourceHeader), "X-App-Source must be stripped before upstream relay")
			model.RecordConsumeLog(c, user.Id, model.RecordConsumeLogParams{
				ModelName: "gpt-4o",
				TokenName: token.Name,
				TokenId:   token.Id,
				Quota:     10,
				Group:     "default",
			})
			c.Status(http.StatusOK)
		})

		cases := []struct {
			name       string
			headerSrc  string
			wantSource string
		}{
			{
				name:       "unset defaults to third_party",
				wantSource: operation_setting.LogSourceThirdParty,
			},
			{
				name:       "built-in zhan_ai recognized without env config",
				headerSrc:  operation_setting.LogSourceZhanAI,
				wantSource: operation_setting.LogSourceZhanAI,
			},
			{
				name:       "unknown X-App-Source falls back to third_party",
				headerSrc:  "unknown_client",
				wantSource: operation_setting.LogSourceThirdParty,
			},
			{
				name:       "spoofed playground header is rejected",
				headerSrc:  operation_setting.LogSourcePlayground,
				wantSource: operation_setting.LogSourceThirdParty,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
				req.Header.Set("Authorization", "Bearer sk-"+token.Key)
				if tc.headerSrc != "" {
					req.Header.Set(operation_setting.LogSourceHeader, tc.headerSrc)
				}
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				require.Equal(t, http.StatusOK, rec.Code)

				var recorded model.Log
				require.NoError(t, db.Where("request_id = ?", rec.Header().Get(common.RequestIdKey)).Take(&recorded).Error)
				assert.Equal(t, tc.wantSource, recorded.Source)
				assert.NotContains(t, recorded.Other, `"source"`)
			})
		}
	})

	t.Run("playground preset and error log record source column", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/pg/chat/completions", nil)
		c.Set("username", user.Username)
		c.Set(common.RequestIdKey, "req-playground-error")
		common.SetContextKey(c, constant.ContextKeyRequestSource, operation_setting.LogSourcePlayground)

		model.RecordErrorLog(c, user.Id, 0, "gpt-4o", "playground-default", "upstream error", 0, 1, false, "default", nil)
		var recorded model.Log
		require.NoError(t, db.Where("request_id = ?", "req-playground-error").Take(&recorded).Error)
		assert.Equal(t, operation_setting.LogSourcePlayground, recorded.Source)
	})

	t.Run("async task snapshot propagates source column and falls back to third_party", func(t *testing.T) {
		bareRec := httptest.NewRecorder()
		bareCtx, _ := gin.CreateTestContext(bareRec)
		assert.Nil(t, service.TaskExecutionSnapshotFromContext(bareCtx))

		reqRec := httptest.NewRecorder()
		reqCtx, _ := gin.CreateTestContext(reqRec)
		reqCtx.Request = httptest.NewRequest(http.MethodPost, "/v1/videos", nil)
		reqCtx.Set(common.RequestIdKey, "req-task-src")
		common.SetContextKey(reqCtx, constant.ContextKeyRequestSource, operation_setting.LogSourceZhanAI)
		snapshot := service.TaskExecutionSnapshotFromContext(reqCtx)
		require.NotNil(t, snapshot)
		assert.Equal(t, operation_setting.LogSourceZhanAI, snapshot.Source)

		task := &model.Task{
			TaskID:     "task-source-1",
			UserId:     user.Id,
			Group:      "default",
			Quota:      50,
			Properties: model.Properties{OriginModelName: "sora-2"},
			PrivateData: model.TaskPrivateData{
				BillingSource: "wallet",
				TokenId:       token.Id,
				Execution:     snapshot,
			},
		}
		require.NoError(t, db.Create(task).Error)
		require.True(t, service.RefundTaskQuota(context.Background(), task, "failed"))

		var refundLog model.Log
		require.NoError(t, db.Where("type = ? AND model_name = ?", model.LogTypeRefund, "sora-2").Order("id desc").Take(&refundLog).Error)
		assert.Equal(t, operation_setting.LogSourceZhanAI, refundLog.Source)

		model.RecordTaskBillingLog(model.RecordTaskBillingLogParams{
			UserId:    user.Id,
			LogType:   model.LogTypeRefund,
			ModelName: "midjourney",
			Quota:     20,
			Group:     "default",
		})
		var fallbackLog model.Log
		require.NoError(t, db.Where("type = ? AND model_name = ?", model.LogTypeRefund, "midjourney").Order("id desc").Take(&fallbackLog).Error)
		assert.Equal(t, operation_setting.LogSourceThirdParty, fallbackLog.Source)
	})
}
