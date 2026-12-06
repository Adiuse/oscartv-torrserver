package settings

import (
	"sync"

	"server/log"
)

type DBReadCache struct {
	lifecycleMutex sync.RWMutex
	db             TorrServerDB
	listCache      map[string][]string
	listCacheMutex sync.RWMutex
	dataCache      map[[2]string][]byte
	dataCacheMutex sync.RWMutex
}

func NewDBReadCache(db TorrServerDB) TorrServerDB {
	cdb := &DBReadCache{
		db:        db,
		listCache: map[string][]string{},
		dataCache: map[[2]string][]byte{},
	}
	return cdb
}

func (v *DBReadCache) CloseDB() {
	v.lifecycleMutex.Lock()
	defer v.lifecycleMutex.Unlock()

	if v.db == nil {
		return
	}

	v.db.CloseDB()
	v.db = nil
	v.listCache = nil
	v.dataCache = nil
}

func (v *DBReadCache) Get(xPath, name string) []byte {
	v.lifecycleMutex.RLock()
	defer v.lifecycleMutex.RUnlock()

	if v.dataCache == nil || v.db == nil {
		return nil
	}

	cacheKey := v.makeDataCacheKey(xPath, name)

	v.dataCacheMutex.RLock()
	if data, ok := v.dataCache[cacheKey]; ok {
		defer v.dataCacheMutex.RUnlock()
		return data
	}
	v.dataCacheMutex.RUnlock()

	data := v.db.Get(xPath, name)

	v.dataCacheMutex.Lock()
	if v.dataCache != nil {
		v.dataCache[cacheKey] = data
	}
	v.dataCacheMutex.Unlock()

	return data
}

func (v *DBReadCache) Set(xPath, name string, value []byte) {
	v.lifecycleMutex.RLock()
	defer v.lifecycleMutex.RUnlock()

	if ReadOnly {
		if IsDebug() {
			log.TLogln("DBReadCache.Set: Read-only DB mode!", name)
		}
		return
	}

	if v.dataCache == nil || v.db == nil {
		log.TLogln("DBReadCache.Set: no dataCache or DB is closed, cannot set", name)
		return
	}

	cacheKey := v.makeDataCacheKey(xPath, name)

	v.dataCacheMutex.Lock()
	if v.dataCache != nil {
		v.dataCache[cacheKey] = value
	}
	v.dataCacheMutex.Unlock()

	v.listCacheMutex.Lock()
	if v.listCache != nil {
		delete(v.listCache, xPath)
	}
	v.listCacheMutex.Unlock()

	v.db.Set(xPath, name, value)
}

func (v *DBReadCache) List(xPath string) []string {
	v.lifecycleMutex.RLock()
	defer v.lifecycleMutex.RUnlock()

	if v.listCache == nil || v.db == nil {
		return nil
	}

	v.listCacheMutex.RLock()
	if names, ok := v.listCache[xPath]; ok {
		defer v.listCacheMutex.RUnlock()
		return names
	}
	v.listCacheMutex.RUnlock()

	names := v.db.List(xPath)

	v.listCacheMutex.Lock()
	if v.listCache != nil {
		v.listCache[xPath] = names
	}
	v.listCacheMutex.Unlock()

	return names
}

func (v *DBReadCache) Rem(xPath, name string) {
	v.lifecycleMutex.RLock()
	defer v.lifecycleMutex.RUnlock()

	if ReadOnly {
		if IsDebug() {
			log.TLogln("DBReadCache.Rem: Read-only DB mode!", name)
		}
		return
	}

	if v.dataCache == nil || v.db == nil {
		log.TLogln("DBReadCache.Rem: no dataCache or DB is closed, cannot remove", name)
		return
	}

	cacheKey := v.makeDataCacheKey(xPath, name)

	v.dataCacheMutex.Lock()
	if v.dataCache != nil {
		delete(v.dataCache, cacheKey)
	}
	v.dataCacheMutex.Unlock()

	v.listCacheMutex.Lock()
	if v.listCache != nil {
		delete(v.listCache, xPath)
	}
	v.listCacheMutex.Unlock()

	v.db.Rem(xPath, name)
}

func (v *DBReadCache) Clear(xPath string) {
	v.lifecycleMutex.RLock()
	defer v.lifecycleMutex.RUnlock()

	if ReadOnly {
		if IsDebug() {
			log.TLogln("DBReadCache.Clear: Read-only DB mode!", xPath)
		}
		return
	}

	if v.db == nil {
		log.TLogln("DBReadCache.Clear: DB is closed, cannot clear", xPath)
		return
	}

	// Clear from underlying DB first
	v.db.Clear(xPath)

	// Clear cache
	v.listCacheMutex.Lock()
	delete(v.listCache, xPath)
	v.listCacheMutex.Unlock()

	// Clear data cache entries for this xPath
	v.dataCacheMutex.Lock()
	for key := range v.dataCache {
		if key[0] == xPath {
			delete(v.dataCache, key)
		}
	}
	v.dataCacheMutex.Unlock()
}

func (v *DBReadCache) makeDataCacheKey(xPath, name string) [2]string {
	return [2]string{xPath, name}
}
