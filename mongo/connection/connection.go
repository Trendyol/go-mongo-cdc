package connection

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Trendyol/go-mongo-cdc/config"
	"github.com/Trendyol/go-mongo-cdc/mongo/message"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

type Client interface {
	Database(name string) Database
	Close(ctx context.Context) error
	Ping(ctx context.Context) error
}

type MongoClient struct {
	client *mongo.Client
}

func (m *MongoClient) GetClient() *mongo.Client {
	return m.client
}

func (m *MongoClient) Database(name string) Database {
	return &mongoDatabaseImpl{db: m.client.Database(name)}
}

func (m *MongoClient) Close(ctx context.Context) error {
	return m.client.Disconnect(ctx)
}

func (m *MongoClient) Ping(ctx context.Context) error {
	return m.client.Ping(ctx, readpref.Primary())
}

type Database interface {
	Collection(name string) Collection
	CollectionWithReadPref(name string, rp *readpref.ReadPref) Collection
	CollectionWithOptions(name string, opts ...options.Lister[options.CollectionOptions]) Collection
	RunCommand(ctx context.Context, runCommand any, opts ...options.Lister[options.RunCmdOptions]) SingleResult
}

type Collection interface {
	Watch(ctx context.Context, pipeline any, opts ...options.Lister[options.ChangeStreamOptions]) (ChangeStream, error)
	FindOne(ctx context.Context, filter any, opts ...options.Lister[options.FindOneOptions]) SingleResult
	Find(ctx context.Context, filter any, opts ...options.Lister[options.FindOptions]) (Cursor, error)
	Aggregate(ctx context.Context, pipeline any, opts ...options.Lister[options.AggregateOptions]) (Cursor, error)
	InsertOne(ctx context.Context, document any, opts ...options.Lister[options.InsertOneOptions]) (InsertResult, error)
	UpdateOne(
		ctx context.Context,
		filter any,
		update any,
		opts ...options.Lister[options.UpdateOneOptions],
	) (UpdateResult, error)
	UpdateMany(
		ctx context.Context,
		filter any,
		update any,
		opts ...options.Lister[options.UpdateManyOptions],
	) (UpdateResult, error)
	FindOneAndUpdate(
		ctx context.Context,
		filter any,
		update any,
		opts ...options.Lister[options.FindOneAndUpdateOptions],
	) SingleResult
	DeleteOne(ctx context.Context, filter any, opts ...options.Lister[options.DeleteOneOptions]) (DeleteResult, error)
	DeleteMany(ctx context.Context, filter any, opts ...options.Lister[options.DeleteManyOptions]) (DeleteResult, error)
	CountDocuments(ctx context.Context, filter any, opts ...options.Lister[options.CountOptions]) (int64, error)
	Indexes() IndexView
}

type ChangeStream interface {
	Next(ctx context.Context) bool
	TryNext(ctx context.Context) bool
	Decode(val any) error
	Err() error
	ID() int64
	Close(ctx context.Context) error
	ResumeToken() []byte
}

type SingleResult interface {
	Decode(v any) error
	Err() error
}

type Cursor interface {
	Next(ctx context.Context) bool
	Decode(val any) error
	Close(ctx context.Context) error
	Err() error
}

type InsertResult interface {
	InsertedID() any
}

type UpdateResult interface {
	MatchedCount() int64
	ModifiedCount() int64
	UpsertedCount() int64
	UpsertedID() any
}

type DeleteResult interface {
	DeletedCount() int64
}

type IndexView interface {
	CreateMany(ctx context.Context, models []mongo.IndexModel, opts ...options.Lister[options.CreateIndexesOptions]) ([]string, error)
}

type mongoDatabaseImpl struct {
	db *mongo.Database
}

type mongoCollectionImpl struct {
	coll *mongo.Collection
}

type mongoChangeStreamImpl struct {
	cs *mongo.ChangeStream
}

type mongoSingleResultImpl struct {
	sr *mongo.SingleResult
}

type mongoCursorImpl struct {
	cursor *mongo.Cursor
}

type mongoInsertResultImpl struct {
	ir *mongo.InsertOneResult
}

type mongoUpdateResultImpl struct {
	ur *mongo.UpdateResult
}

type mongoDeleteResultImpl struct {
	dr *mongo.DeleteResult
}

type mongoIndexViewImpl struct {
	iv mongo.IndexView
}

// NormalizeURI preserves explicit mongodb:// or mongodb+srv:// schemes (normalizing the scheme
// prefix to lowercase as required by mongo-driver/v2) and prepends mongodb:// otherwise.
func NormalizeURI(raw string) string {
	trimmed := strings.TrimSpace(raw)
	lower := strings.ToLower(trimmed)
	switch {
	case strings.HasPrefix(lower, "mongodb://"):
		return "mongodb://" + trimmed[len("mongodb://"):]
	case strings.HasPrefix(lower, "mongodb+srv://"):
		return "mongodb+srv://" + trimmed[len("mongodb+srv://"):]
	default:
		return "mongodb://" + trimmed
	}
}

func buildTLSConfig(cfg config.TLSConfig) (*tls.Config, error) {
	if !cfg.Enabled {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // Explicit user-configured TLS option for self-signed clusters.
	}

	if cfg.CAFile != "" {
		caPEM, err := os.ReadFile(filepath.Clean(cfg.CAFile))
		if err != nil {
			return nil, fmt.Errorf("read TLS CA file %q: %w", cfg.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("parse TLS CA PEM from %q", cfg.CAFile)
		}
		tlsCfg.RootCAs = pool
	}

	if cfg.CertKeyFile != "" {
		pemBytes, err := os.ReadFile(filepath.Clean(cfg.CertKeyFile))
		if err != nil {
			return nil, fmt.Errorf("read TLS cert/key file %q: %w", cfg.CertKeyFile, err)
		}
		cert, err := tls.X509KeyPair(pemBytes, pemBytes)
		if err != nil {
			return nil, fmt.Errorf("parse TLS client cert/key from %q: %w", cfg.CertKeyFile, err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return tlsCfg, nil
}

func buildClientOptions(cfg config.MongoDB) (*options.ClientOptions, error) {
	clientOpts := options.Client().
		SetRetryWrites(true).
		SetRetryReads(true).
		SetReadPreference(readpref.Primary()).
		ApplyURI(NormalizeURI(cfg.Connection.URI))

	if strings.TrimSpace(cfg.Connection.ReadPreference) != "" {
		rp, err := ResolveReadPreference(cfg.Connection)
		if err != nil {
			return nil, err
		}
		clientOpts.SetReadPreference(rp)
	}

	if cfg.Connection.Username != "" && cfg.Connection.Password != "" {
		var cred options.Credential
		if clientOpts.Auth != nil {
			cred = *clientOpts.Auth
		}
		cred.Username = cfg.Connection.Username
		cred.Password = cfg.Connection.Password
		switch {
		case cfg.Connection.AuthSource != "":
			cred.AuthSource = cfg.Connection.AuthSource
		case cred.AuthSource != "":
		case uriQueryParam(cfg.Connection.URI, "authsource") != "":
			cred.AuthSource = uriQueryParam(cfg.Connection.URI, "authsource")
		default:
			cred.AuthSource = "admin"
		}
		clientOpts.SetAuth(cred)
	}

	tlsCfg, err := buildTLSConfig(cfg.Connection.TLS)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		clientOpts.SetTLSConfig(tlsCfg)
	}

	if cfg.ConnectionPool.MaxPoolSize > 0 {
		clientOpts.SetMaxPoolSize(cfg.ConnectionPool.MaxPoolSize)
	}
	if cfg.ConnectionPool.MinPoolSize > 0 {
		clientOpts.SetMinPoolSize(cfg.ConnectionPool.MinPoolSize)
	}
	if cfg.ConnectionPool.MaxIdleTimeMS > 0 {
		clientOpts.SetMaxConnIdleTime(time.Duration(cfg.ConnectionPool.MaxIdleTimeMS) * time.Millisecond)
	}

	if cfg.Timeouts.ConnectTimeoutMS > 0 {
		clientOpts.SetConnectTimeout(time.Duration(cfg.Timeouts.ConnectTimeoutMS) * time.Millisecond)
	}
	if cfg.Timeouts.ServerSelectionTimeoutMS > 0 {
		clientOpts.SetServerSelectionTimeout(time.Duration(cfg.Timeouts.ServerSelectionTimeoutMS) * time.Millisecond)
	}

	return clientOpts, nil
}

// ResolveReadPreference resolves the MongoDB read preference for data reads (bootstrap and change streams).
// Explicit Connection.ReadPreference takes precedence over a URI readPreference parameter; when neither is set,
// readpref.Primary() is returned.
func ResolveReadPreference(cfg config.Connection) (*readpref.ReadPref, error) {
	raw := strings.TrimSpace(cfg.ReadPreference)
	if raw == "" {
		raw = strings.TrimSpace(uriQueryParam(cfg.URI, "readPreference"))
	}
	if raw == "" {
		return readpref.Primary(), nil
	}
	mode, err := readpref.ModeFromString(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid readPreference %q: %w", raw, err)
	}
	return readpref.New(mode)
}

func uriQueryParam(rawURI, wantKey string) string {
	idx := strings.Index(rawURI, "?")
	if idx == -1 || idx+1 >= len(rawURI) {
		return ""
	}
	values, err := url.ParseQuery(rawURI[idx+1:])
	if err != nil {
		return ""
	}
	for k, vals := range values {
		if strings.EqualFold(k, wantKey) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

// NewMongoClient connects to MongoDB using driver v2 and verifies connectivity with a primary ping.
func NewMongoClient(ctx context.Context, cfg config.MongoDB) (Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	clientOpts, err := buildClientOptions(cfg)
	if err != nil {
		return nil, err
	}

	client, err := mongo.Connect(clientOpts)
	if err != nil {
		return nil, err
	}

	pingTimeout := 10 * time.Second
	if cfg.Timeouts.PingTimeoutMS > 0 {
		pingTimeout = time.Duration(cfg.Timeouts.PingTimeoutMS) * time.Millisecond
	}
	pingCtx, pingCancel := context.WithTimeout(ctx, pingTimeout)
	defer pingCancel()

	if err = client.Ping(pingCtx, readpref.Primary()); err != nil {
		discCtx, discCancel := context.WithTimeout(context.Background(), 5*time.Second)
		discErr := client.Disconnect(discCtx)
		discCancel()
		return nil, errors.Join(err, discErr)
	}

	return &MongoClient{client: client}, nil
}

func (d *mongoDatabaseImpl) Collection(name string) Collection {
	return &mongoCollectionImpl{coll: d.db.Collection(name)}
}

func (d *mongoDatabaseImpl) CollectionWithReadPref(name string, rp *readpref.ReadPref) Collection {
	opts := options.Collection().SetReadPreference(rp)
	return &mongoCollectionImpl{coll: d.db.Collection(name, opts)}
}

func (d *mongoDatabaseImpl) CollectionWithOptions(name string, opts ...options.Lister[options.CollectionOptions]) Collection {
	return &mongoCollectionImpl{coll: d.db.Collection(name, opts...)}
}

func (d *mongoDatabaseImpl) RunCommand(
	ctx context.Context,
	runCommand any,
	opts ...options.Lister[options.RunCmdOptions],
) SingleResult {
	return &mongoSingleResultImpl{sr: d.db.RunCommand(ctx, runCommand, opts...)}
}

func (c *mongoCollectionImpl) Watch(
	ctx context.Context,
	pipeline any,
	opts ...options.Lister[options.ChangeStreamOptions],
) (ChangeStream, error) {
	cs, err := c.coll.Watch(ctx, pipeline, opts...)
	if err != nil {
		return nil, err
	}
	return &mongoChangeStreamImpl{cs: cs}, nil
}

func (c *mongoCollectionImpl) FindOne(
	ctx context.Context,
	filter any,
	opts ...options.Lister[options.FindOneOptions],
) SingleResult {
	return &mongoSingleResultImpl{sr: c.coll.FindOne(ctx, filter, opts...)}
}

func (c *mongoCollectionImpl) Find(
	ctx context.Context,
	filter any,
	opts ...options.Lister[options.FindOptions],
) (Cursor, error) {
	cursor, err := c.coll.Find(ctx, filter, opts...)
	if err != nil {
		return nil, err
	}
	return &mongoCursorImpl{cursor: cursor}, nil
}

func (c *mongoCollectionImpl) Aggregate(
	ctx context.Context,
	pipeline any,
	opts ...options.Lister[options.AggregateOptions],
) (Cursor, error) {
	cursor, err := c.coll.Aggregate(ctx, pipeline, opts...)
	if err != nil {
		return nil, err
	}
	return &mongoCursorImpl{cursor: cursor}, nil
}

func (c *mongoCollectionImpl) InsertOne(
	ctx context.Context,
	document any,
	opts ...options.Lister[options.InsertOneOptions],
) (InsertResult, error) {
	result, err := c.coll.InsertOne(ctx, document, opts...)
	if err != nil {
		return nil, err
	}
	return &mongoInsertResultImpl{ir: result}, nil
}

func (c *mongoCollectionImpl) UpdateOne(
	ctx context.Context,
	filter any,
	update any,
	opts ...options.Lister[options.UpdateOneOptions],
) (UpdateResult, error) {
	result, err := c.coll.UpdateOne(ctx, filter, update, opts...)
	if err != nil {
		return nil, err
	}
	return &mongoUpdateResultImpl{ur: result}, nil
}

func (c *mongoCollectionImpl) DeleteOne(
	ctx context.Context,
	filter any,
	opts ...options.Lister[options.DeleteOneOptions],
) (DeleteResult, error) {
	result, err := c.coll.DeleteOne(ctx, filter, opts...)
	if err != nil {
		return nil, err
	}
	return &mongoDeleteResultImpl{dr: result}, nil
}

func (c *mongoCollectionImpl) DeleteMany(
	ctx context.Context,
	filter any,
	opts ...options.Lister[options.DeleteManyOptions],
) (DeleteResult, error) {
	result, err := c.coll.DeleteMany(ctx, filter, opts...)
	if err != nil {
		return nil, err
	}
	return &mongoDeleteResultImpl{dr: result}, nil
}

func (c *mongoCollectionImpl) UpdateMany(
	ctx context.Context,
	filter any,
	update any,
	opts ...options.Lister[options.UpdateManyOptions],
) (UpdateResult, error) {
	result, err := c.coll.UpdateMany(ctx, filter, update, opts...)
	if err != nil {
		return nil, err
	}
	return &mongoUpdateResultImpl{ur: result}, nil
}

func (c *mongoCollectionImpl) FindOneAndUpdate(
	ctx context.Context,
	filter any,
	update any,
	opts ...options.Lister[options.FindOneAndUpdateOptions],
) SingleResult {
	return &mongoSingleResultImpl{sr: c.coll.FindOneAndUpdate(ctx, filter, update, opts...)}
}

func (c *mongoCollectionImpl) CountDocuments(
	ctx context.Context,
	filter any,
	opts ...options.Lister[options.CountOptions],
) (int64, error) {
	return c.coll.CountDocuments(ctx, filter, opts...)
}

func (c *mongoCollectionImpl) Indexes() IndexView {
	return &mongoIndexViewImpl{iv: c.coll.Indexes()}
}

func (cs *mongoChangeStreamImpl) Next(ctx context.Context) bool {
	return cs.cs.Next(ctx)
}

func (cs *mongoChangeStreamImpl) TryNext(ctx context.Context) bool {
	return cs.cs.TryNext(ctx)
}

func (cs *mongoChangeStreamImpl) Decode(val any) error {
	if len(cs.cs.Current) > 0 {
		switch dst := val.(type) {
		case bson.Unmarshaler:
			return dst.UnmarshalBSON(cs.cs.Current)
		case *bson.M:
			return message.UnmarshalDocument(cs.cs.Current, dst)
		default:
			return bson.Unmarshal(cs.cs.Current, val)
		}
	}
	return cs.cs.Decode(val)
}

func (cs *mongoChangeStreamImpl) Err() error {
	return cs.cs.Err()
}

func (cs *mongoChangeStreamImpl) ID() int64 {
	return cs.cs.ID()
}

func (cs *mongoChangeStreamImpl) Close(ctx context.Context) error {
	return cs.cs.Close(ctx)
}

func (cs *mongoChangeStreamImpl) ResumeToken() []byte {
	tok := cs.cs.ResumeToken()
	if len(tok) == 0 {
		return nil
	}
	out := make([]byte, len(tok))
	copy(out, tok)
	return out
}

func (sr *mongoSingleResultImpl) Decode(v any) error {
	return sr.sr.Decode(v)
}

func (sr *mongoSingleResultImpl) Err() error {
	return sr.sr.Err()
}

func (c *mongoCursorImpl) Next(ctx context.Context) bool {
	return c.cursor.Next(ctx)
}

func (c *mongoCursorImpl) Decode(val any) error {
	if len(c.cursor.Current) > 0 {
		switch dst := val.(type) {
		case *bson.M:
			return message.UnmarshalDocument(c.cursor.Current, dst)
		case bson.Unmarshaler:
			return dst.UnmarshalBSON(c.cursor.Current)
		default:
			return bson.Unmarshal(c.cursor.Current, val)
		}
	}
	return c.cursor.Decode(val)
}

func (c *mongoCursorImpl) Close(ctx context.Context) error {
	return c.cursor.Close(ctx)
}

func (c *mongoCursorImpl) Err() error {
	return c.cursor.Err()
}

func (ur *mongoUpdateResultImpl) MatchedCount() int64 {
	return ur.ur.MatchedCount
}

func (ur *mongoUpdateResultImpl) ModifiedCount() int64 {
	return ur.ur.ModifiedCount
}

func (ur *mongoUpdateResultImpl) UpsertedCount() int64 {
	return ur.ur.UpsertedCount
}

func (ur *mongoUpdateResultImpl) UpsertedID() any {
	return ur.ur.UpsertedID
}

func (ir *mongoInsertResultImpl) InsertedID() any {
	return ir.ir.InsertedID
}

func (dr *mongoDeleteResultImpl) DeletedCount() int64 {
	return dr.dr.DeletedCount
}

func (iv *mongoIndexViewImpl) CreateMany(
	ctx context.Context,
	models []mongo.IndexModel,
	opts ...options.Lister[options.CreateIndexesOptions],
) ([]string, error) {
	return iv.iv.CreateMany(ctx, models, opts...)
}
