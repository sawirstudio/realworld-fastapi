from typing_extensions import Annotated, Optional, Dict, Generic, TypeVar, List, Any, Tuple
from fastapi import FastAPI, APIRouter, HTTPException, Depends, Request
from dotenv import load_dotenv
import os
import json
from contextlib import asynccontextmanager
import asyncpg
from loguru import logger
from pydantic import BaseModel
import datetime
import hashlib
from slugify import slugify
from bcrypt import hashpw, checkpw, gensalt
from random import choice
from string import ascii_uppercase
from zlib import crc32

T = TypeVar('T')

dbpool: Optional[asyncpg.Pool] = None

class Serial(dict):
    def __getitem__(self, key):
        return f"${list(self.keys()).index(key) + 1}"

class Meta(BaseModel):
    per_page: int
    last_page: int
    current_page: int
    total: int

class Collection(BaseModel, Generic[T]):
    data: List[T]
    meta: Meta

class Data(BaseModel, Generic[T]):
    data: T

class UserData(BaseModel):
    name: str
    bio: str | None
    image: str | None
    following: bool = False

class User(UserData):
    id: int
    email: str

class UserCreate(BaseModel):
    name: str
    email: str
    password: str
    password_confirmation: str

class ArticleCreate(BaseModel):
    title: str
    excerpt: str | None = None
    content: str | None = None
    tags: List[str] | None = None
class ArticleData(BaseModel):
    title: str
    slug: str
    excerpt: str | None
    content: str | None
    author: UserData | None
    favorited: bool
    favorites_count: int | None = None
    created_at: datetime.datetime | None
    tags: List[str] = []

class CommentData(BaseModel):
    content: str
    created_at: datetime.datetime | None
    author: UserData | None

class CommentCreate(BaseModel):
    content: str

class NewAccessToken(BaseModel):
    user: UserData
    token: str

@asynccontextmanager
async def lifespan(app: FastAPI):
    global dbpool
    logger.info('init env')
    load_dotenv()
    logger.info('init db')
    dbpool = await asyncpg.create_pool(dsn=os.getenv("DATABASE_URL"))
    logger.info('init app')
    yield
    logger.info('closing db')
    await dbpool.close()
    logger.info('closing app')

async def get_db() -> asyncpg.Pool:
    global dbpool
    if dbpool is None:
        raise ConnectionError("db conn pool not initialized")
    return dbpool

app = FastAPI(lifespan=lifespan, title="Realworld Fast API")
@app.get("/up", include_in_schema=False)
def healthcheck()->str:
    return "OK"

async def get_current_user(request: Request, db: Annotated[asyncpg.Pool, Depends(get_db)]) -> User | None:
    auth = request.headers.get('Authorization')
    if auth is None:
        return None
    async with db.acquire() as conn:
        con: asyncpg.Connection = conn
        try:
            id, plain_text_token  = auth.replace('Bearer ', '').split('|')
            hashed_token = hashlib.sha256(plain_text_token.encode())
            params = Serial({k: v for k, v in {"id": id, "token": hashed_token}.items() if v is not None})
            sql = """
                select users.* from personal_access_tokens p
                left join users on users.id = p.tokenable_id
                and p.tokenable_type = "App\\Models\\User"
                where p.id = {id} and p.token = {token}
                """
            data = await con.fetchrow(sql, *params.values())
            return None if data is None else User.model_construct(**data)
        except ValueError as e:
            logger.error(e)
            raise HTTPException(400, "Invalid token")
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal server error")

api = APIRouter(prefix="/api")
@api.get("/tags")
async def get_tags(dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                   per_page: int = 15,
                   page: int = 1) -> Collection[str]:
    offset: int = (page - 1) * per_page
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        await con.set_type_codec('json',encoder=json.dumps,decoder=json.loads,schema='pg_catalog')
        params = Serial({k: v for k, v in {'per_page': per_page, 'page': page, 'offset': offset}.items() if v is not None})
        sql = """
                with m as (
                select {per_page}::numeric as per_page,
                            count(*)::numeric as total,
                            {page}::numeric as current_page,
                            ceil(count(*)::numeric / {per_page}::numeric) as last_page
                        from tags
                )
                select
                (select coalesce(json_agg(t.name), '[]'::json) from (select name from tags limit {per_page} offset {offset})t) data,
                (select to_json(o) from (select * from m)o)::json meta
                """.format_map(params)
        try:
            data = await con.fetchrow(sql, *params.values())
            return Collection[str](**data)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error")

@api.get("/articles")
async def get_articles(dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                       user: Annotated[User | None, Depends(get_current_user)],
                       per_page: int | None = 15,
                       page: int | None = 1,
                       tag: str | None = None,
                       author: str | None = None,
                        ) -> Collection[ArticleData]:
    offset = (page - 1) * per_page
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        await con.set_type_codec('json',encoder=json.dumps,decoder=json.loads,schema='pg_catalog')
        params = Serial({k: v for k, v in {
            'per_page': per_page,
            'page': page,
            'offset': offset,
            'author': author,
            'tag': tag,
            'user': 0 if user is None else user.id
        }.items() if v is not None})
        sql = f"""with m as (
                        select
                                {{per_page}}::numeric as per_page,
                                {{page}}::numeric as current_page,
                                count(*) as total,
                                ceil(count(*)::numeric / {{per_page}}::numeric) last_page
                        from articles
                        where articles.deleted_at is null
                        {"" if tag is None else """
                        and exists(select * from article_tags
                                        where article_tags.article_id = articles.id
                                        and article_tags.tag_id = (select id from tags where tags.name = {tag}))
                        """}
                        {"" if author is None else """
                        and user_id = (select id from users where users.name = {author})
                        """}
                    )
                    select
                    (select coalesce(json_agg(a), '[]'::json) data from (
                            select title, slug, excerpt, content, created_at,
                            (select exists(select * from favorites where articles.id = favorites.article_id and favorites.user_id = {{user}})) favorited,
                            (select count(*) from favorites where articles.id = favorites.article_id) favorites_count,
                            (select coalesce(json_agg(t.name), '[]'::json) from (select name from tags where id in (select tag_id from article_tags where article_tags.article_id = articles.id))t) tags,
                            (select to_json(a) from (select name, bio, image, (select exists (select * from followers where followers.user_id = articles.user_id and followers.follower_id = {user})) following from users where articles.user_id = users.id)a) author
                            from articles where articles.deleted_at is null
                            {"" if tag is None else """
                        and exists(select * from article_tags
                                        where article_tags.article_id = articles.id
                                        and article_tags.tag_id = (select id from tags where tags.name = {tag}))
                        """}
                        {"" if author is None else """
                        and user_id = (select id from users where users.name = {author})
                        """}
                        limit {{per_page}} offset {{offset}}
                            )a
                        ),
                        (select to_json(me) meta from (select * from m) me)
                    """.format_map(params)
        try:
            data = await con.fetchrow(sql, *params.values())
            return Collection[ArticleData](**data)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error.")

@api.post("/articles", status_code=201)
async def create_article(user: Annotated[User | None, Depends(get_current_user)],
                         dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                         data: ArticleCreate
                         )->ArticleData:
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        await con.set_type_codec('json',encoder=json.dumps,decoder=json.loads,schema='pg_catalog')
        slug = slugify(data.title)
        original_slug = slug
        counter = 0
        unique = False
        while unique is False:
            try:
                exists = await con.fetchrow("""
                                            select exists(
                                                select * from articles where articles.deleted_at is null and articles.slug = $1)
                                            """, slug)
                if dict(exists)['exists'] is True:
                    counter += 1
                    slug = slugify(f"{original_slug} {counter}")
                else:
                    unique = True
            except Exception as e:
                logger.error(e)
                raise HTTPException(500, detail="Internal server error")
        try:
            async with con.transaction():
                params = Serial(data.model_dump())
                inserted = await con.fetchrow("""
                                          insert into articles (title, slug, user_id, excerpt, content, created_at, updated_at)
                                          values ({title}, {slug}, {user}, {excerpt}, {content}, now(), now())
                                          returning id, title, slug, excerpt, content
                                          """.format_map(params), *params.values())
                new_data = dict(inserted)
                new_data.update({'author': user})
                new_data.update({'tags': data.tags})
                if len(data.tags) > 0:
                    await con.executemany("insert into tags (name) values ($1) on conflict (name) do nothing", data.tags)
                    params = Serial({'tags': data.tags})
                    await con.execute("""
                                       merge into article_tags
                                       using (select {article} as article_id, tags.id as tag_id
                                                from tags
                                                where tags.name in {tags}) d
                                        on article_tags.article_id = d.article_id
                                        and article_tags.tag_id = d.tag_id
                                        when not matched then
                                            insert (article_id, tag_id, created_at, updated_at)
                                            values (d.article_id, d.tag_id, now(), now())
                                        when not matched by source and article_tags.article_id = ${article}
                                        then delete;
                                       """.format_map(params), *params.values())
                return Data[ArticleData](**{'data': new_data})
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal server error")

@api.get("/articles/{id}")
async def get_article(id: str,
                      user: Annotated[User | None, Depends(get_current_user)],
                      dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                      ) -> Data[ArticleData]:
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        await con.set_type_codec('json',encoder=json.dumps,decoder=json.loads,schema='pg_catalog')
        params = Serial({k: v for k, v in {'id': id, 'user': 0 if user is None else user.id}.items() if v is not None})
        sql = """
            select
            (select to_json(
                title, slug, excerpt, content, created_at,
                (select exists(select * from favorites where articles.id = favorites.article_id and favorites.user_id = {user})) favorited,
                (select count(*) from favorites where articles.id = favorites.article_id) favorites_count,
                (select coalesce(json_agg(t.name), '[]'::json) from (select name from tags where id in (select tag_id from article_tags where article_tags.article_id = articles.id))t) tags,
                (select to_json(a) from (select name, bio, image, (select exists (select * from followers where followers.user_id = articles.user_id and followers.follower_id = {user})) following from users where articles.user_id = users.id)a) author
                from articles
                where
                articles.deleted_at is null
                and articles.slug = {id}
            )) data
            """
        try:
            data = await con.fetchrow(sql, *params.values())
            return Data[ArticleData](**data)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error")

@api.delete("/articles/{id}", status_code=204)
async def delete_article(id: str,
                         user: Annotated[User | None, Depends(get_current_user)],
                         dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                         ):
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        await con.set_type_codec('json',encoder=json.dumps,decoder=json.loads,schema='pg_catalog')
        updated = await con.fetchrow("""
                                  update articles set deleted_at = now() where slug = $1 and user_id = $2
                                  returning id
                                  """, id, user.id)
        if dict(updated).get('id') is None:
            raise HTTPException(403, "Unauthorized")

@api.put("/articles/{id}", status_code=204)
async def update_article(id: str,
                         user: Annotated[User | None, Depends(get_current_user)],
                         dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                         data: ArticleCreate,
                         ):
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        try:
            if data.tags is not None:
                if len(data.tags) == 0:
                    await con.execute("""
                                    delete from article_tags where article_id = (select a.id from articles a where a.slug = $1)
                                    """, id)
                else:
                    await con.execute("""
                                      with article as (
                                          select id from articles where slug = $1
                                      )
                                      merge into article_tags a
                                      using (select article.id as article_id, id as tag_id from tags where tags.name = any($1::text[])) t
                                      on a.article_id = t.article_id and a.tag_id = t.tag_id
                                      when not matched then
                                      insert (article_id, tag_id, created_at, updated_at) values (t.article_id, t.tag_id, now(), now())
                                      when not matched by source and a.article_id = article.id then
                                      delete;
                                      """, data.tags)
            params = Serial({'slug': id, 'title': data.title, 'excerpt': data.excerpt, 'content': data.content})
            updated = await con.fetchrow("""
                                         update articles set
                                            title = coalesce({title}, title),
                                            excerpt = coalesce({excerpt}, excerpt),
                                            content = coalesce({content}, content)
                                            updated_at = now()
                                            where slug = {slug}
                                            returning id, title, slug, excerpt, content, created_at
                                         """.format_map(params), params.values())

        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error")


@api.post("/articles/{id}/favorite", status_code=204)
async def favorite_article(id: str,
                           user: Annotated[User | None, Depends(get_current_user)],
                           dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                           ):
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        try:
            await con.execute("""
                           insert into favorites (article_id, user_id, created_at, updated_at) values ((select u.id from articles u where u.slug = $1), $2, now(), now())
                           on conflict (follower_id, article_id) do nothing
                           """, id, user.id)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error")

@api.post("/articles/{id}/unfavorite", status_code=204)
async def unfavorite_article(id: str,
                           user: Annotated[User | None, Depends(get_current_user)],
                           dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                           ):
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        try:
            await con.execute("""
                           delete from favorites
                           where article_id = (select u.id from articles u where u.slug = $1)
                           and user_id = $2
                           """, id, user.id)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error")

@api.get("/articles/{id}/comments")
async def get_comments(id: str,
                       user: Annotated[User | None, Depends(get_current_user)],
                       dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                       per_page: int = 15,
                       page: int = 1,
                       ) -> Collection[CommentData]:
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        await con.set_type_codec('json',encoder=json.dumps,decoder=json.loads,schema='pg_catalog')
        params = Serial({k: v for k, v in {'id': id, 'per_page': per_page,'page': page, 'user': 0 if user is None else user.id}.items() if v is not None})
        data = await con.fetch("""
            with m as (
                select
                {per_page}::numeric as per_page,
                {page}::numeric as current_page,
                count(*) as total,
                ceil(count(*)::numeric / {per_page}::numeric) as last_page
                from comments where
                comments.deleted_at is null
                and comments.article_id = {id}
            )
            select
            (select json_agg(
                select content, created_at,
                (select to_json(u) from (select name, bio, image from users where users.id = comments.user_id)u) author
                from comments
                where comments.deleted_at is null
                and comments.article_id = {id}
            )) data,
            (select to_json(select * from m))meta
            """, *params.values())
        return Collection[CommentData](**data)

@api.post("/articles/{id}/comments", status_code=201)
async def create_comment(user: Annotated[User | None, Depends(get_current_user)],
                         dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                         data: CommentCreate,
                         ) -> Data[CommentData]:
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        await con.set_type_codec('json',encoder=json.dumps,decoder=json.loads,schema='pg_catalog')
        try:
            data = await con.fetchrow("""
                                      with c as (
                                        insert into comments (article_id, user_id, content, created_at, updated_at)
                                        values ((select a.id from articles a where a.slug = $1), $2, $3, now(), now())
                                        returning id, content, created_at
                                      )
                                      select to_json(
                                          select id, content, created_at, (select to_json(u) from (select name, image, bio from users)u)author
                                          from comments
                                      ) data
                                      """, id, user.id, data.content)
            return Data[CommentData](**data)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, "Internal Server Error")

@api.put("/comments/{id}", status_code=204)
async def update_comment(id:int,
                         user: Annotated[User | None, Depends(get_current_user)],
                         dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                         data: CommentCreate,
                         ):
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        try:
            updated = await con.fetchrow("""
                                         update comments set
                                            content = coalesce($1, content),
                                            updated_at = now()
                                        where user_id = $2
                                        and id = $3
                                         """, data.content, user.id, id)
            return Data[CommentData](**updated)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error")

@api.delete('/comments/{id}', status_code=204)
async def delete_comment(user: Annotated[User | None, Depends(get_current_user)],
                         dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                         ):
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        try:
            data = await con.fetchrow("""
                                      delete from comments
                                      where id = $1 and user_id = $2
                                      returning id, content
                                      """, id, user.id)
            if data is None:
                raise HTTPException(500, detail="Internal Server Error")
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal server error")

@api.get('/user')
async def get_user(user: Annotated[User | None, Depends(get_current_user)]):
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    return Data[UserData](**{'data': user.model_dump()})

@api.get("/profiles/{id}")
async def get_profile(id: str,
                      user: Annotated[User | None, Depends(get_current_user)],
                      dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                      )->Data[UserData]:
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        await con.set_type_codec('json',encoder=json.dumps,decoder=json.loads,schema='pg_catalog')
        try:
            profile = await con.fetchrow("""
                                         select to_json(
                                         select name, email, bio, (select to_json(select * from followers where followers.user_id = users.id and followers.follower_id = $1)) following
                                         from users
                                         where name = $2
                                         ) data
                                         """, 0 if user is None else user.id, id)
            return Data[UserData].model_construct(**profile)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error")

@api.post("/profiles/{id}/follow", status_code=204)
async def follow_profile(id: str,
                         user: Annotated[User | None, Depends(get_current_user)],
                         dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                         ):
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        try:
            await con.execute("""
                           insert into followers (user_id, follower_id, created_at, updated_at) values ((select u.id from users u where u.name = $1), $2, now(), now())
                           on conflict (follower_id, user_id) do nothing
                           """, id, user.id)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error")

@api.post("/profiles/{id}/unfollow", status_code=204)
async def unfollow_profile(id: str,
                           user: Annotated[User | None, Depends(get_current_user)],
                         dbpool: Annotated[asyncpg.Pool, Depends(get_db)],
                           ):
    if user is None:
        raise HTTPException(401, detail="Unauthenticated")
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        try:
            await con.execute("""
                           delete from followers
                           where user_id = (select u.id from users u where u.name = $1)
                           and follower_id = $2
                           """, id, user.id)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error")

@api.post('/users')
async def create_user(data: UserCreate, dbpool: Annotated[asyncpg.Pool, Depends(get_db)]) -> NewAccessToken:
    hashed_password = hashpw(data.password, gensalt())
    token_entropy = ''.join(choice(ascii_uppercase) for i in range(40))
    crc32b = crc32(token_entropy).to_bytes(16).decode()
    plain_text_token = token_entropy + crc32b
    token = hashlib.sha256(plain_text_token)
    async with dbpool.acquire() as conn:
        con: asyncpg.Connection = conn
        await con.set_type_codec('json',encoder=json.dumps,decoder=json.loads,schema='pg_catalog')
        params = Serial({
            'name': data.name, 'email': data.email, 'password': hashed_password,
            'token': token, 'plain_text_token': plain_text_token,
            })
        try:
            inserted = await con.fetchrow("""
                     with u as (
                        insert into users (name, email, password, created_at, updated_at)
                        values ({name}, {email}, {password}, now(), now())
                        returning id, name, email, bio, image
                     ),
                     tok as (
                        insert into personal_access_tokens
                        (token, abilities, expires_at, tokenable_type, tokenable_id, created_at, updated_at)
                        values
                        ({token}, '["*"]', null, 'App\\Model\\User', u.id, now(), now())
                        returning id
                    )
                     select
                        (select to_json(u) from u) user,
                        (select tok.id || '|' || {plain_text_token}) plain_text_token
                     commit;
                     """.format_map(params), *params.values())
            return NewAccessToken(**inserted)
        except Exception as e:
            logger.error(e)
            raise HTTPException(500, detail="Internal Server Error")




app.include_router(api)