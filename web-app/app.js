import express from 'express';
import { track, onlyHost, connectProducer } from './utils.js';
import dotenv from 'dotenv';
import config from '../config.json' with { type: 'json' };
const { HOSTS, ARTICLES, POSTS, TAGS, DATASETS } = config;
dotenv.config({ path: '../.env' });
const PORT = process.env.PORT || 3000;

const app = express();
app.set('trust proxy', true); 
app.use(express.json());

// The generator supplies IPs via X-Forwarded-For, they must show up in req.ip.
// Host gating: a route registered for a host only runs when req.hostname
// matches, otherwise the request falls through to the 404 handler (which
// still tracks it). Unknown hostnames fall through the same way.
// ----------------------------------------------------------------------------
// ROUTES: techcreator.io
// ----------------------------------------------------------------------------
app.get('/', onlyHost('techcreator.io'), (req, res) => {
  res.status(200).send('techcreator.io — home');
  track(req);
});

app.get('/articles', onlyHost('techcreator.io'), (req, res) => {
  res.status(200).send('techcreator.io — article listing');
  track(req);
});

app.get('/articles/:slug', onlyHost('techcreator.io'), (req, res, next) => {
  if (!ARTICLES.includes(req.params.slug)) return next('route');
  res.status(200).send(`techcreator.io — article: ${req.params.slug}`);
  track(req);
});

app.get('/newsletter', onlyHost('techcreator.io'), (req, res) => {
  res.status(200).send('techcreator.io — newsletter signup');
  track(req);
});

app.get('/about', onlyHost('techcreator.io'), (req, res) => {
  res.status(200).send('techcreator.io — about');
  track(req);
});

// ----------------------------------------------------------------------------
// ROUTES: devblog.com
// ----------------------------------------------------------------------------
app.get('/', onlyHost('devblog.com'), (req, res) => {
  res.status(200).send('devblog.com — home');
  track(req);
});

app.get('/posts', onlyHost('devblog.com'), (req, res) => {
  res.status(200).send('devblog.com — post listing');
  track(req);
});

app.get('/posts/:slug', onlyHost('devblog.com'), (req, res, next) => {
  if (!POSTS.includes(req.params.slug)) return next('route');
  res.status(200).send(`devblog.com — post: ${req.params.slug}`);
  track(req);
});

app.get('/tags/:tag', onlyHost('devblog.com'), (req, res, next) => {
  if (!TAGS.includes(req.params.tag)) return next('route');
  res.status(200).send(`devblog.com — posts tagged: ${req.params.tag}`);
  track(req);
});

// ----------------------------------------------------------------------------
// ROUTES: datacatalog.com
// ----------------------------------------------------------------------------
app.get('/', onlyHost('datacatalog.com'), (req, res) => {
  res.status(200).send('datacatalog.com — home');
  track(req);
});

app.get('/search', onlyHost('datacatalog.com'), (req, res) => {
  const q = typeof req.query.q === 'string' ? req.query.q : '';
  res.status(200).send(`datacatalog.com — search${q ? ` (q=${q})` : ''}`);
  track(req);
});

app.get('/datasets', onlyHost('datacatalog.com'), (req, res) => {
  res.status(200).send('datacatalog.com — dataset listing');
  track(req);
});

app.get('/datasets/:id', onlyHost('datacatalog.com'), (req, res, next) => {
  if (!DATASETS.includes(req.params.id)) return next('route');
  res.status(200).send(`datacatalog.com — dataset: ${req.params.id}`);
  track(req);
});

app.get('/request', onlyHost('datacatalog.com'), (req, res) => {
  res.status(200).send('datacatalog.com — data request form');
  track(req);
});

app.get('/request/success', onlyHost('datacatalog.com'), (req, res) => {
  res.status(200).send('datacatalog.com — request received');
  track(req);
});

// ----------------------------------------------------------------------------
// FALLBACKS — 404 catch-all + error handler
// ----------------------------------------------------------------------------
// Last route: unmatched paths, wrong-host requests, invalid slug/id/tag and
app.use((req, res) => {
  res.status(404).send('404 — page not found');
});

// Error handler: log loudly, respond 500
app.use((err, req, res, next) => { // eslint-disable-line no-unused-vars
  console.error('[error] unhandled error:', err);
  if (!res.headersSent) {
    res.status(500).send('500 — internal server error');
  }
});


const bootstrap = async () => {
  await connectProducer(); 
  app.listen(PORT, () => {
    console.log(`listening on :${PORT} for ${Object.keys(HOSTS).join(', ')} `);
  });
};

bootstrap();